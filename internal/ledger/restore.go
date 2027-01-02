package ledger

import (
	"cmp"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/internal/domain"
)

var (
	// ErrWhole says that there is nothing to accept: the store holds every block that is known.
	ErrWhole = errors.New("ledger: the store is not behind")
	// ErrCannotPass says that a number is missing below objects that are there, or that more objects in a row are no blocks
	// than a restore can pass. No entry can name that. The store must be put right.
	ErrCannotPass = errors.New("ledger: a restore cannot pass what is wrong")
	// errGivenUp says that a restore gave up what this copy read. It must begin again.
	errGivenUp = fmt.Errorf("%w: a restore was accepted", ErrBehind)
)

// Begins gives the first block of the oldest epoch after the given one, or nil when there is none. It reads few headers:
// the epoch of a block is never below that of the one before.
func (r Reader) Begins(ctx context.Context, epoch int64) (*Block, error) {
	// first looks at n, and past objects that are no blocks, for the next header. It gives 0 where the ledger ends.
	first := func(n int64) (at, of int64, err error) {
		for range maxSkipped + 2 {
			h, _, err := r.header(ctx, n)
			switch {
			case err == nil:
				return n, h.Epoch, nil
			case errs.Is(err, "not_found"):
				return 0, 0, nil
			case !errors.Is(err, ErrBehind) && !errors.Is(err, ErrNewer):
				return 0, 0, err
			}
			n++
		}
		return 0, 0, nil
	}
	// The blocks up to low are not after the epoch. high is the first number known to be, or to be above the ledger.
	low, high, found := int64(0), int64(1), int64(0)
	for ; ; high *= 2 {
		at, of, err := first(high)
		if err != nil {
			return nil, err
		}
		if at == 0 {
			break
		}
		if of > epoch {
			found = at
			break
		}
		low = at
		high = at
	}
	for high-low > 1 {
		middle := low + (high-low)/2
		at, of, err := first(middle)
		if err != nil {
			return nil, err
		}
		switch {
		case at == 0:
			high = middle
		case of > epoch:
			high, found = middle, at
		default:
			low = max(middle, at)
		}
	}
	if found == 0 {
		return nil, nil
	}
	return r.Block(ctx, found)
}

// givenUp is true for a block that is not of this ledger any more, because the epoch after its own began at its number or
// before. Then nothing that it says counts, and the store is not behind because of it.
func (r Reader) givenUp(ctx context.Context, m domain.Mark) (bool, error) {
	b, err := r.Begins(ctx, m.Epoch)
	if err != nil || b == nil {
		return false, err
	}
	if exposed, err := r.exposed(ctx, b); err != nil || exposed {
		return exposed, err
	}
	return m.N >= b.N-int64(len(b.Skipped())), nil
}

// exposed tells whether the keys before a block that begins an epoch were stolen or lost later. A signature of them proves
// nothing by itself: a thief can sign any number. An accepted restore goes on with the same keys.
func (r Reader) exposed(ctx context.Context, b *Block) (bool, error) {
	for b != nil {
		if reason, ok := b.Renewed(); ok {
			return reason == Stolen || reason == Lost, nil
		}
		var err error
		if b, err = r.Begins(ctx, b.Epoch); err != nil {
			return false, err
		}
	}
	return false, nil
}

// Accepted tells who accepted the restore that a block begins with, and the first number that it gave up.
func (b *Block) Accepted() (ref string, from int64, ok bool) {
	entry, ok := b.begins()
	if reason, _ := entry.Get("reason").Text(); !ok || reason != reasonRestored {
		return "", 0, false
	}
	ref, _ = entry.Get("by").Get("ref").Text()
	return ref, b.N - int64(len(b.Skipped())), true
}

// Restored is what an accepted restore wrote.
type Restored struct {
	*Block
	// Behind are the later blocks that were known and that are given up.
	Behind []domain.Mark
}

// Restore accepts that the store is behind: it begins a new epoch after the last block that is left, and names what is given
// up. by is who accepted it, and also are entries of the same block: those that say who that is. It works beside the loop of
// this ledger, because the conditional write is the only lock. After it every copy must begin again.
func (l *Ledger) Restore(ctx context.Context, by record.Value, also ...record.Value) (*Restored, error) {
	var more []Entry
	for _, v := range also {
		e, err := NewEntry(v)
		if err != nil {
			return nil, err
		}
		more = append(more, e)
	}
	for range restoreTries {
		out, ours, err := l.restore(ctx, by, more)
		if err != nil || ours {
			return out, err
		}
	}
	return nil, unavailable(errors.New("other blocks came first"))
}

const restoreTries = 5

func (l *Ledger) restore(ctx context.Context, by record.Value, also []Entry) (*Restored, bool, error) {
	// What is known outside is read before the store, as for each block.
	known, err := l.knownOutside(ctx)
	if err != nil {
		return nil, false, err
	}
	w := walk{r: l.o.Reader}
	senders, err := noSenders(nil)
	if err != nil {
		return nil, false, err
	}
	err = l.o.after(ctx, 0, func(n int64) error {
		b, err := w.step(ctx, n)
		if b != nil {
			senders = b.Senders
			if err := l.inForce(ctx, b); err != nil {
				return err
			}
		}
		return err
	})
	if errors.Is(err, ErrBehind) || w.over {
		return nil, false, ErrCannotPass
	}
	if err != nil {
		return nil, false, err
	}
	// No epoch of a pair is used again, also when no block ever began it.
	epoch, err := l.o.Pairs.Newest(ctx)
	if err != nil {
		return nil, false, unavailable(err)
	}
	var behind []domain.Mark
	for _, m := range known {
		epoch = max(epoch, m.Epoch)
		settled, err := l.settled(ctx, m)
		if err != nil {
			return nil, false, err
		}
		if !settled {
			behind = append(behind, m)
		}
	}
	if len(behind) == 0 && len(w.held) == 0 {
		return nil, false, ErrWhole
	}
	slices.SortFunc(behind, func(a, b domain.Mark) int {
		return cmp.Or(cmp.Compare(a.Epoch, b.Epoch), cmp.Compare(a.N, b.N), cmp.Compare(a.Hash, b.Hash))
	})
	behind = slices.Compact(behind)
	var skipped []Skip
	for _, n := range w.held {
		digest, err := l.o.digest(ctx, n)
		if err != nil {
			return nil, false, err
		}
		skipped = append(skipped, Skip{n, digest})
		// An object can be a true block in a place where it does not fit.
		if h, _, err := l.o.header(ctx, n); err == nil {
			epoch = max(epoch, h.Epoch)
		}
	}
	// This copy writes the one block, on what it just read and not on what it had read before.
	own := New(l.o)
	own.o.Seen = func(context.Context, *Block) error { return nil }
	own.o.Senders = func([]Entry) (record.Hash, error) { return senders, nil }
	if w.before != nil {
		own.head, own.hash = *w.before, w.hash
		epoch = max(epoch, w.before.Epoch)
	}
	from := own.head.N + int64(len(skipped)) + 1
	signers, err := l.o.Pairs.Open(ctx, epoch+1)
	if err != nil {
		return nil, false, err
	}
	entry, err := restoredEntry(signers, by, from, behind, skipped)
	if err != nil {
		return nil, false, err
	}
	b, ours, err := own.putAt(ctx, from, epoch+1, append([]Entry{entry}, also...), signers)
	if err != nil || !ours {
		return nil, false, err
	}
	logx.Event(ctx, "ledger.restored", logx.Count(len(behind)))
	l.restart()
	return &Restored{b, behind}, true, nil
}

// knownOutside gives every block that is known outside the store: that of the mark, that of the cache, and those that the
// store was found to lack.
func (l *Ledger) knownOutside(ctx context.Context) ([]domain.Mark, error) {
	out, err := l.o.Later.Later(ctx)
	if err != nil {
		return nil, unavailable(err)
	}
	mark, marked, err := l.o.Marks.Mark(ctx)
	if err != nil {
		return nil, unavailable(err)
	}
	if marked {
		out = append(out, mark)
	}
	// A cache that is away keeps nothing back here: what it knows would be missing in the entry for good.
	text, there, err := l.o.Newest.Newest(ctx)
	if err != nil {
		return nil, unavailable(err)
	}
	if signed, err := base64.StdEncoding.DecodeString(text); there && err == nil {
		m, err := l.shown(ctx, signed)
		if err == nil {
			out = append(out, m)
		} else if !errors.Is(err, errNotOurs) {
			return nil, err
		}
	}
	return out, nil
}

// restoredEntry is the entry that accepts a restore. The keys stay those of the epoch before.
func restoredEntry(signers []record.Signer, by record.Value, from int64, behind []domain.Mark, skipped []Skip) (Entry, error) {
	var ids, later, passed []record.Value
	for _, s := range signers {
		ids = append(ids, record.TextValue(s.Public().ID()))
	}
	for _, m := range behind {
		later = append(later, record.ObjectValue(record.Field("epoch", record.WholeValue(m.Epoch)), record.Field("n", record.WholeValue(m.N)),
			record.Field("hash", record.TextValue(m.Hash))))
	}
	for _, s := range skipped {
		passed = append(passed, record.ObjectValue(record.Field("n", record.WholeValue(s.N)), record.Field("digest", record.TextValue(s.Digest))))
	}
	return NewEntry(record.ObjectValue(record.Field("kind", record.TextValue(kindEpoch)), record.Field("reason", record.TextValue(reasonRestored)),
		record.Field("keys", publicKeysOf(signers)), record.Field("previous", record.ArrayValue(ids...)), record.Field("from", record.WholeValue(from)),
		record.Field("by", by), record.Field("behind", record.ArrayValue(later...)), record.Field("skipped", record.ArrayValue(passed...))))
}
