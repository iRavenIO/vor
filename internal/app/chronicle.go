package app

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/internal/ledger"
)

// mostTurns is how many turns of one alert wait for a ledger that cannot be written.
const mostTurns = 32

// turn says that an alert rose or ended.
type turn struct{ key, state string }

// chronicle writes into the ledger what happened to Vör itself: which version began to write, and each alert that rose or
// ended. Nothing acts on these entries. A turn that the ledger cannot take waits, until this copy ends.
type chronicle struct {
	entered *entered
	// version is that of this copy, and forms the hash of its list of forms.
	version, forms string

	mu    sync.Mutex
	turns []turn
	begun bool
	kick  chan struct{}
}

func newChronicle(entered *entered, version, forms string) *chronicle {
	return &chronicle{entered: entered, version: version, forms: forms, kick: make(chan struct{}, 1)}
}

// takeOver takes the turns that still waited when a restore was accepted. before is nil at the first start.
func (c *chronicle) takeOver(before *chronicle) {
	if before == nil {
		return
	}
	before.mu.Lock()
	defer before.mu.Unlock()
	c.turns = slices.Clone(before.turns)
}

// told notes a turn of an alert. It never waits: the ledger itself may be the one that tells.
func (c *chronicle) told(key, state string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	last, count := -1, 0
	for i, t := range c.turns {
		if t.key == key {
			last, count = i, count+1
		}
	}
	switch {
	case last >= 0 && c.turns[last].state == state:
		return
	case count >= mostTurns:
		// The state before the last turn was this one.
		c.turns = slices.Delete(c.turns, last, last+1)
		return
	}
	c.turns = append(c.turns, turn{key, state})
	select {
	case c.kick <- struct{}{}:
	default:
	}
}

// next gives the oldest turn that waits.
func (c *chronicle) next() (turn, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.turns) == 0 {
		return turn{}, false
	}
	return c.turns[0], true
}

// done removes a turn. Others may have come and gone behind it in the meantime.
func (c *chronicle) done(t turn) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.turns) > 0 && c.turns[0] == t {
		c.turns = c.turns[1:]
	}
}

// write enters what waits. follow answers when every block of the ledger was seen.
func (c *chronicle) write(ctx context.Context, follow func(ctx context.Context) error, add func(ctx context.Context, entries ...record.Value) (*ledger.Receipt, error)) error {
	text := func(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }
	// once writes an entry unless the ledger says the same already, also when another copy is first.
	once := func(name, value string, members ...record.Member) error {
		for range enterTries {
			if err := follow(ctx); err != nil {
				return err
			}
			if is, ok := c.entered.value(name); ok && is == value {
				return nil
			}
			if _, err := add(ctx, record.ObjectValue(members...)); err == nil || !errors.Is(err, ledger.ErrDropped) {
				return err
			}
		}
		return errNotEntered
	}
	// Only at the start: while an upgrade runs, copies of two versions are there, and each says so once.
	if !c.begun {
		err := once(writerName, c.version, text("kind", ledger.KindWriter), text("version", c.version), text("forms", c.forms))
		if err != nil {
			return err
		}
		c.begun = true
	}
	for {
		t, ok := c.next()
		if !ok {
			return nil
		}
		if err := once(alertName(t.key), t.state, text("kind", ledger.KindAlert), text("key", t.key), text("state", t.state)); err != nil {
			return err
		}
		c.done(t)
	}
}

// run enters what happens until ctx ends. What could not be entered is tried again each minute.
func (c *chronicle) run(ctx context.Context, follow func(ctx context.Context) error, add func(ctx context.Context, entries ...record.Value) (*ledger.Receipt, error)) {
	tick := time.NewTicker(enterEvery)
	defer tick.Stop()
	for {
		if err := c.write(ctx, follow, add); err != nil && ctx.Err() == nil {
			logx.Event(ctx, "chronicle.not_entered", logx.ErrorKind("ledger"))
		}
		select {
		case <-ctx.Done():
			return
		case <-c.kick:
		case <-tick.C:
		}
	}
}
