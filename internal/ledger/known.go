package ledger

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/internal/domain"
)

// BehindAlert is raised while the store lacks a block that Vör signed.
const BehindAlert = "vor.ledger.behind"

// Newest keeps the newest signed header in a second place outside the object store. It may forget.
type Newest interface {
	Newest(ctx context.Context) (string, bool, error)
	SetNewest(ctx context.Context, signed string) error
}

// Later keeps the blocks that Vör signed and that the store was found to lack, so that every copy stops.
type Later interface {
	Later(ctx context.Context) ([]domain.Mark, error)
	AddLater(ctx context.Context, m domain.Mark) error
}

// nowhere is used where a ledger has neither.
type nowhere struct{}

func (nowhere) Newest(context.Context) (string, bool, error) { return "", false, nil }
func (nowhere) SetNewest(context.Context, string) error      { return nil }
func (nowhere) Later(context.Context) ([]domain.Mark, error) { return nil, nil }
func (nowhere) AddLater(context.Context, domain.Mark) error  { return nil }

// errNotOurs says that a header does not prove a block of this ledger.
var errNotOurs = errors.New("ledger: the header is not one of this ledger")

func lacks(m domain.Mark) error {
	return fmt.Errorf("%w: block %d of epoch %d was signed, and the store does not hold it", ErrBehind, m.N, m.Epoch)
}

// shown gives the block that a signed header names. Only the receipt keys of its epoch prove it.
func (l *Ledger) shown(ctx context.Context, signed []byte) (domain.Mark, error) {
	epoch, err := epochOf(signed)
	if err != nil {
		return domain.Mark{}, errNotOurs
	}
	keys, err := l.o.Keys(ctx, epoch)
	if err != nil {
		return domain.Mark{}, unavailable(err)
	}
	h, hash, err := openHeader(signed, keys)
	if err != nil || h.Tenant != l.o.Tenant {
		return domain.Mark{}, errNotOurs
	}
	return domain.Mark{Epoch: h.Epoch, N: h.N, Hash: hash.String()}, nil
}

// holds tells whether the store holds a block that Vör signed. An object in its place that does not pass is not it.
func (l *Ledger) holds(ctx context.Context, m domain.Mark) (bool, error) {
	hash, err := l.o.hash(ctx, m.N)
	if errs.Is(err, "not_found") || errors.Is(err, ErrBehind) || errors.Is(err, ErrNewer) {
		return false, nil
	}
	return err == nil && hash.String() == m.Hash, err
}

// Known takes a signed header that somebody outside holds. One that Vör signed and that the store lacks proves that the
// store is behind: then no copy writes until it is put right. One that proves nothing is ignored and counted in the log.
// Any goroutine may call it.
func (l *Ledger) Known(ctx context.Context, signed []byte) error {
	m, err := l.shown(ctx, signed)
	if errors.Is(err, errNotOurs) {
		l.ignored.Add(1)
		logx.Event(ctx, "ledger.known_ignored")
		return nil
	}
	if err != nil {
		return err
	}
	if there, err := l.holds(ctx, m); err != nil || there {
		return err
	}
	after, err := l.o.Begins(ctx, m.Epoch)
	if err != nil {
		return err
	}
	exposed, err := l.o.exposed(ctx, after)
	if err != nil {
		return err
	}
	if exposed {
		l.ignored.Add(1)
		logx.Event(ctx, "ledger.known_ignored")
		return nil
	}
	return l.hold(ctx, m)
}

// settled is true for a block that the store holds, and for one that a restore gave up.
func (l *Ledger) settled(ctx context.Context, m domain.Mark) (bool, error) {
	there, err := l.holds(ctx, m)
	if err != nil || there {
		return there, err
	}
	return l.o.givenUp(ctx, m)
}

// Ignored is how many signed headers this copy was shown that proved nothing, since its start.
func (l *Ledger) Ignored() int64 { return l.ignored.Load() }

// hold compares a block that Vör signed with the store, and notes one that the store lacks.
func (l *Ledger) hold(ctx context.Context, m domain.Mark) error {
	there, err := l.settled(ctx, m)
	if err != nil || there {
		return err
	}
	if err := l.o.Later.AddLater(ctx, m); err != nil {
		logx.Event(ctx, "ledger.later_not_noted")
	}
	return lacks(m)
}

// newest gives the block that the other place names, or false. A place that does not answer stops nothing: the mark and
// the senders are asked as well.
func (l *Ledger) newest(ctx context.Context) (domain.Mark, bool, error) {
	text, there, err := l.o.Newest.Newest(ctx)
	if err != nil || !there || text == l.noted {
		return domain.Mark{}, false, nil
	}
	signed, err := base64.StdEncoding.DecodeString(text)
	if err != nil {
		return domain.Mark{}, false, nil
	}
	m, err := l.shown(ctx, signed)
	if errors.Is(err, errNotOurs) {
		logx.Event(ctx, "ledger.newest_ignored")
		return domain.Mark{}, false, nil
	}
	return m, err == nil, err
}

// note keeps the head in the other place.
func (l *Ledger) note(ctx context.Context) {
	if len(l.signed) == 0 {
		return
	}
	text := base64.StdEncoding.EncodeToString(l.signed)
	if err := l.o.Newest.SetNewest(ctx, text); err != nil {
		logx.Event(ctx, "ledger.newest_not_noted")
		return
	}
	l.noted = text
}

// outside compares the store with what was known outside it before the store was read.
func (l *Ledger) outside(ctx context.Context, newest domain.Mark, known bool) error {
	if known {
		if err := l.hold(ctx, newest); err != nil {
			return err
		}
	}
	later, err := l.o.Later.Later(ctx)
	if err != nil {
		return unavailable(err)
	}
	for _, m := range later {
		// One that was found again is not read each time: from then on the head and the mark say when the store goes back.
		if l.found[m] {
			continue
		}
		there, err := l.settled(ctx, m)
		if err != nil {
			return err
		}
		if !there {
			return lacks(m)
		}
		l.found[m] = true
	}
	return nil
}
