// Package check holds the daily check of the store: every block of the ledger, and every segment that the ledger names.
package check

import (
	"context"
	"strconv"
	"time"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

// FailedAlert is raised while the newest check found a fault.
const FailedAlert = "vor.check.failed"

const (
	// mostNamed is how many damaged objects an alert names, so that it fits into one message. It says how many there are.
	mostNamed = 1000
	// lookEvery is how often a copy asks whether a check is due, and againAfter how long it waits after one that the store or
	// the queue broke off.
	lookEvery  = time.Minute
	againAfter = 10 * time.Minute
	// lockLife is how long a copy that stopped in the middle keeps the others from checking.
	lockLife = 5 * time.Minute
)

// Chain reads the ledger. A ledger.Reader is one.
type Chain interface {
	Audit(ctx context.Context, each func(b *ledger.Block) error) (ledger.Audit, error)
	Block(ctx context.Context, n int64) (*ledger.Block, error)
}

// Segments gives the hash of a stored segment as it lies there. *segment.Store is one.
type Segments interface {
	Digest(ctx context.Context, object string) (string, error)
}

// Entered gives what the ledger says last of each thing. *store.Settings is one.
type Entered interface {
	Entered(ctx context.Context) (map[string]domain.Entered, error)
}

// Alerts tells of a fault. It is what the ledger has too.
type Alerts interface {
	Raise(ctx context.Context, key string, data map[string]any) error
	Clear(ctx context.Context, key string) error
}

// Commands sends the command that a check is done. A *queue.Conn is one.
type Commands interface {
	PublishAs(ctx context.Context, subject, id string, actor queue.Actor, data any) error
}

// Lock keeps two copies from checking at once. A cache.Client is one.
type Lock interface {
	SetNX(ctx context.Context, key, value string, life time.Duration) (bool, error)
	Expire(ctx context.Context, key string, life time.Duration) error
	Del(ctx context.Context, key string) error
}

// Checker checks the store. All its members are needed.
type Checker struct {
	Chain    Chain
	Segments Segments
	Entered  Entered
	Alerts   Alerts
	Commands Commands
	Lock     Lock
	Clock    clock.Clock
	Tenant   string
	// Hours is the time between two checks.
	Hours func() int64

	// next is when this copy looks again.
	next time.Time
}

// Fault is an object that is damaged or missing. Block is the block that it is, or that names it.
type Fault struct {
	Object string
	Block  int64
}

// Check goes over the whole store and gives the number of the last block and every fault. It writes nothing. An error
// means that the store did not answer: then nothing is known.
func (c *Checker) Check(ctx context.Context) (through int64, faults []Fault, err error) {
	var segments []Fault
	audit, err := c.Chain.Audit(ctx, func(b *ledger.Block) error {
		for _, e := range b.Entries {
			if e.Kind != ledger.KindSegment {
				continue
			}
			object, _ := e.Value.Get("object").Text()
			want, _ := e.Value.Get("object_hash").Text()
			have, err := c.Segments.Digest(ctx, object)
			if err != nil && !errs.Is(err, "not_found") {
				return err
			}
			if have != want {
				segments = append(segments, Fault{object, b.N})
			}
		}
		return nil
	})
	if err != nil {
		return 0, nil, err
	}
	for _, f := range audit.Faults {
		faults = append(faults, Fault{f.Object, f.N})
	}
	for _, f := range segments {
		if !audit.Passed[f.Block] {
			faults = append(faults, f)
		}
	}
	return audit.Through, faults, nil
}

// Run checks the store when a check is due, until ctx ends.
func (c *Checker) Run(ctx context.Context) {
	tick := time.NewTicker(lookEvery)
	defer tick.Stop()
	for {
		c.Look(ctx)
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// Look checks the store when the newest check that the ledger has is older than it may be.
func (c *Checker) Look(ctx context.Context) {
	now := c.Clock.Now()
	if now.Before(c.next) {
		return
	}
	failed := func(why logx.Word) {
		if ctx.Err() == nil {
			logx.Event(ctx, "check.not_done", logx.ErrorKind(why))
		}
		c.next = now.Add(againAfter)
	}
	due, err := c.due(ctx, now)
	if err != nil {
		failed("database")
		return
	}
	if !due {
		return
	}
	key := cache.Key("vor", c.Tenant, "check")
	// Without the cache two copies may check at once. The ledger still takes one entry.
	if mine, err := c.Lock.SetNX(ctx, key, "1", lockLife); err == nil && !mine {
		return
	}
	held, release := context.WithCancel(ctx)
	defer func() { release(); _ = c.Lock.Del(context.WithoutCancel(ctx), key) }()
	go c.hold(held, key)

	through, faults, err := c.Check(ctx)
	if err != nil {
		failed("store")
		return
	}
	if through == 0 {
		return
	}
	if err := c.tell(ctx, through, faults); err != nil {
		failed("queue")
		return
	}
	// The entry may take a while: this copy does not begin again before it is there.
	c.next = now.Add(againAfter)
	logx.Event(ctx, "check.done", logx.Count(len(faults)))
}

// due tells whether the newest check is older than it may be, or there is none.
func (c *Checker) due(ctx context.Context, now time.Time) (bool, error) {
	all, err := c.Entered.Entered(ctx)
	if err != nil {
		return false, err
	}
	is, ok := all[domain.CheckedName]
	if !ok {
		return true, nil
	}
	b, err := c.Chain.Block(ctx, is.Block)
	if err != nil {
		// The block itself may be what is damaged.
		return true, nil
	}
	return !now.Before(b.Time().Add(time.Duration(c.Hours()) * time.Hour)), nil
}

// hold keeps the lock while the check runs.
func (c *Checker) hold(ctx context.Context, key string) {
	tick := time.NewTicker(lockLife / 5)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			_ = c.Lock.Expire(ctx, key, lockLife)
		}
	}
}

// tell names the faults in the alert, and has ingest write the entry of the check.
func (c *Checker) tell(ctx context.Context, through int64, faults []Fault) error {
	var objects []string
	for _, f := range faults[:min(len(faults), mostNamed)] {
		objects = append(objects, f.Object)
	}
	var err error
	if len(faults) > 0 {
		err = c.Alerts.Raise(ctx, FailedAlert, map[string]any{"faults": len(faults), "objects": objects, "through": through})
	} else {
		err = c.Alerts.Clear(ctx, FailedAlert)
	}
	if err != nil {
		return err
	}
	note := domain.CheckNote{V: domain.NoteForm, What: domain.NoteChecked, Through: through, Faults: int64(len(faults))}
	id := "vor-checked-" + strconv.FormatInt(through, 10) + "-" + strconv.Itoa(len(faults))
	return c.Commands.PublishAs(ctx, domain.NoteCommand, id, queue.Actor{}, note)
}
