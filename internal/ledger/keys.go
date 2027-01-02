package ledger

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/logx"
)

// The reasons for new receipt keys. After Changed the epoch before is still worth what it was. After the other two a
// signature of its keys proves nothing by itself.
const (
	Changed = "changed"
	Stolen  = "stolen"
	Lost    = "lost"
)

var (
	// ErrKeysClosed says that the receipt keys of the newest block cannot be opened, so that nothing can be signed.
	ErrKeysClosed = errors.New("ledger: the receipt keys cannot be opened")
	// ErrKeysOpen says that the receipt keys are not lost: they can be opened.
	ErrKeysOpen = errors.New("ledger: the receipt keys can be opened")
	// ErrKeysNew says that other new keys came first.
	ErrKeysNew = errors.New("ledger: other receipt keys came first")
)

// Pairs are the receipt keys with their private parts. A pair is in force once a block begins its epoch. Until then only
// that block can be signed with it, and an epoch that a restore begins has the newest pair that is in force.
type Pairs interface {
	// Newest gives the highest epoch that has a pair, in force or not.
	Newest(ctx context.Context) (int64, error)
	// Open gives the pair that signs the blocks of an epoch. The error is ErrKeysClosed when it will not open.
	Open(ctx context.Context, epoch int64) ([]record.Signer, error)
	// Make gives a new pair for an epoch of that number or a higher one. A pair that no block named yet is taken again.
	Make(ctx context.Context, epoch int64) (int64, []record.Signer, error)
	// InForce tells whether a block was taken that began the epoch of a pair.
	InForce(ctx context.Context, epoch int64) (bool, error)
	// Begun puts the pair of an epoch in force, from block n on. A second time changes nothing.
	Begun(ctx context.Context, epoch, n int64) error
}

// Renewed tells whether a block begins an epoch with new receipt keys, and why.
func (b *Block) Renewed() (reason string, ok bool) {
	entry, ok := b.begins()
	reason, _ = entry.Get("reason").Text()
	return reason, ok && (reason == Changed || reason == Stolen || reason == Lost)
}

// vouched checks a block that brings new receipt keys: it names them and those before, and the keys before signed it too,
// unless they were lost.
func (r Reader) vouched(ctx context.Context, b *Block, keys record.Keys) error {
	reason, ok := b.Renewed()
	if !ok {
		return nil
	}
	before, err := r.before(ctx, b.Epoch)
	if err != nil {
		return unavailable(err)
	}
	entry := b.Entries[0].Value
	var named, previous []string
	for _, k := range entry.Get("keys").Items() {
		id, _ := k.Get("key_id").Text()
		named = append(named, id)
	}
	for _, k := range entry.Get("previous").Items() {
		id, _ := k.Text()
		previous = append(previous, id)
	}
	if !same(named, keys) || !same(previous, before) {
		return &damaged{b.N, errors.New("it names other receipt keys than those that are known")}
	}
	if reason == Lost {
		return nil
	}
	if _, _, err := openHeader(b.Signed, before); err != nil {
		return &damaged{b.N, fmt.Errorf("the keys before did not sign the new ones: %w", err)}
	}
	return nil
}

func same(ids []string, keys record.Keys) bool {
	slices.Sort(ids)
	return slices.Equal(ids, slices.Sorted(maps.Keys(keys)))
}

// before gives the keys that were in force before an epoch.
func (r Reader) before(ctx context.Context, epoch int64) (record.Keys, error) {
	if r.Before == nil {
		return r.Keys(ctx, epoch-1)
	}
	return r.Before(ctx, epoch)
}

// signers gives the pair of an epoch. It is opened once.
func (l *Ledger) signers(ctx context.Context, epoch int64) ([]record.Signer, error) {
	if l.pair.epoch != epoch {
		opened, err := l.o.Pairs.Open(ctx, epoch)
		if err != nil {
			return nil, err
		}
		l.pair = pair{epoch, opened}
	}
	return l.pair.signers, nil
}

type pair struct {
	epoch   int64
	signers []record.Signer
}

// inForce notes the pair of a block that brings new keys. A block on the word of the new keys alone counts only when this
// copy can open them: who can write to the store alone cannot make one. Once a copy took it, it counts for all, also when
// these keys are lost in their turn.
func (l *Ledger) inForce(ctx context.Context, b *Block) error {
	reason, ok := b.Renewed()
	if !ok {
		return nil
	}
	taken, err := l.o.Pairs.InForce(ctx, b.Epoch)
	if err != nil {
		return unavailable(err)
	}
	if taken {
		return nil
	}
	if reason == Lost {
		if _, err := l.o.Pairs.Open(ctx, b.Epoch); err != nil {
			return err
		}
	}
	if err := l.o.Pairs.Begun(ctx, b.Epoch, b.N); err != nil {
		return unavailable(err)
	}
	return nil
}

// turn is a change of the keys that waits for the loop.
type turn struct {
	reason string
	by     record.Value
	also   []Entry
	answer chan turned
}

type turned struct {
	block *Block
	err   error
}

// Renew begins an epoch with new receipt keys. by is who asked for it, and also are entries of the same block: those that
// say who that is.
func (l *Ledger) Renew(ctx context.Context, reason string, by record.Value, also ...record.Value) (*Block, error) {
	t := &turn{reason: reason, by: by, answer: make(chan turned, 1)}
	for _, v := range also {
		e, err := NewEntry(v)
		if err != nil {
			return nil, err
		}
		t.also = append(t.also, e)
	}
	select {
	case l.turns <- t:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-l.done:
		return nil, ErrStopped
	}
	select {
	case a := <-t.answer:
		return a.block, a.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (l *Ledger) renew(ctx context.Context, t *turn) (*Block, error) {
	if err := l.follow(ctx); err != nil {
		l.tell(ctx, err)
		return nil, err
	}
	from := l.head.Epoch
	// The keys are opened anew: a copy that has them in memory says nothing of whether they can still be opened.
	signers, err := l.o.Pairs.Open(ctx, from)
	switch {
	case t.reason == Lost && err == nil:
		return nil, ErrKeysOpen
	case t.reason == Lost && errors.Is(err, ErrKeysClosed):
		signers = nil
	case err != nil:
		return nil, err
	}
	before, err := l.o.Keys(ctx, from)
	if err != nil {
		return nil, unavailable(err)
	}
	epoch, made, err := l.o.Pairs.Make(ctx, from+1)
	if err != nil {
		return nil, err
	}
	for {
		entry, err := renewedEntry(t.reason, made, slices.Sorted(maps.Keys(before)), l.head.N+1, t.by)
		if err != nil {
			return nil, err
		}
		b, ours, err := l.putAt(ctx, l.head.N+1, epoch, append([]Entry{entry}, t.also...), append(slices.Clone(signers), made...))
		if err != nil {
			l.tell(ctx, err)
			return nil, err
		}
		if ours {
			l.tell(ctx, nil)
			l.point(ctx, b.N)
			logx.Event(ctx, "ledger.keys_changed")
			return b, nil
		}
		if err := l.follow(ctx); err != nil {
			l.tell(ctx, err)
			return nil, err
		}
		if l.head.Epoch != from {
			return nil, ErrKeysNew
		}
	}
}

func renewedEntry(reason string, signers []record.Signer, previous []string, from int64, by record.Value) (Entry, error) {
	var ids []record.Value
	for _, id := range previous {
		ids = append(ids, record.TextValue(id))
	}
	return NewEntry(record.ObjectValue(record.Field("kind", record.TextValue(kindEpoch)), record.Field("reason", record.TextValue(reason)),
		record.Field("keys", publicKeysOf(signers)), record.Field("previous", record.ArrayValue(ids...)), record.Field("from", record.WholeValue(from)),
		record.Field("by", by)))
}
