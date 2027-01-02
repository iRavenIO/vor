package check

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

var start = time.Date(2027, 1, 2, 10, 0, 0, 0, time.UTC)

// world is a store with a ledger of two blocks, each with one segment.
type world struct {
	t       *testing.T
	clock   *testkit.FakeClock
	blocks  []*ledger.Block
	audit   ledger.Audit
	objects map[string]string
	entered map[string]domain.Entered
	walks   int
	away    error
	queue   error
	locked  bool
	sent    []domain.CheckNote
	ids     []string
	alerts  []string
	data    map[string]any
}

func (w *world) Audit(_ context.Context, each func(b *ledger.Block) error) (ledger.Audit, error) {
	w.walks++
	for _, b := range w.blocks {
		if err := each(b); err != nil {
			return ledger.Audit{}, err
		}
	}
	return w.audit, nil
}

func (w *world) Block(_ context.Context, n int64) (*ledger.Block, error) {
	if n > int64(len(w.blocks)) {
		return nil, errors.New("damaged")
	}
	return w.blocks[n-1], nil
}

func (w *world) Digest(_ context.Context, object string) (string, error) {
	if w.away != nil {
		return "", w.away
	}
	hash, ok := w.objects[object]
	if !ok {
		return "", errs.New("not_found")
	}
	return hash, nil
}

func (w *world) Entered(context.Context) (map[string]domain.Entered, error) { return w.entered, nil }

func (w *world) Raise(_ context.Context, key string, data map[string]any) error {
	w.alerts, w.data = append(w.alerts, "raised "+key), data
	return nil
}

func (w *world) Clear(_ context.Context, key string) error {
	w.alerts = append(w.alerts, "cleared "+key)
	return nil
}

func (w *world) PublishAs(_ context.Context, subject, id string, _ queue.Actor, data any) error {
	require.Equal(w.t, domain.NoteCommand, subject)
	if w.queue != nil {
		return w.queue
	}
	w.sent, w.ids = append(w.sent, data.(domain.CheckNote)), append(w.ids, id)
	return nil
}

func (w *world) SetNX(context.Context, string, string, time.Duration) (bool, error) {
	if w.locked {
		return false, nil
	}
	w.locked = true
	return true, nil
}
func (w *world) Expire(context.Context, string, time.Duration) error { return nil }
func (w *world) Del(context.Context, string) error                   { w.locked = false; return nil }

func newWorld(t *testing.T) (*world, *Checker) {
	w := &world{t: t, clock: testkit.Clock(start), audit: ledger.Audit{Through: 2}, objects: map[string]string{}, entered: map[string]domain.Entered{}}
	for i, name := range []string{"one", "two"} {
		w.objects[name] = "sha384:" + name
		e := ledger.Entry{Kind: ledger.KindSegment, Value: record.ObjectValue(record.Field("object", record.TextValue(name)), record.Field("object_hash", record.TextValue("sha384:"+name)))}
		w.blocks = append(w.blocks, &ledger.Block{N: int64(i + 1), At: start.UnixMicro(), Entries: []ledger.Entry{e}})
	}
	return w, &Checker{Chain: w, Segments: w, Entered: w, Alerts: w, Commands: w, Lock: w, Clock: w.clock, Tenant: "tnt_one", Hours: func() int64 { return 24 }}
}

func TestCheck_NamesEveryFault(t *testing.T) {
	w, c := newWorld(t)
	through, faults, err := c.Check(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 2, through)
	require.Empty(t, faults)

	w.objects["one"] = "sha384:other"
	delete(w.objects, "two")
	w.audit.Faults = []ledger.Fault{{N: 1, Object: "block", Why: errors.New("x")}}
	_, faults, err = c.Check(t.Context())
	require.NoError(t, err)
	require.Equal(t, []Fault{{"block", 1}, {"one", 1}, {"two", 2}}, faults)

	// What a passed block names is not part of the ledger.
	w.audit.Passed = map[int64]bool{2: true}
	_, faults, err = c.Check(t.Context())
	require.NoError(t, err)
	require.Equal(t, []Fault{{"block", 1}, {"one", 1}}, faults)

	w.away = errors.New("away")
	_, _, err = c.Check(t.Context())
	require.Error(t, err, "a store that is away is not a store with faults")
}

// A check is due when the newest one of the ledger is a day old, whichever copy did it.
func TestLook_WhenItIsDue(t *testing.T) {
	w, c := newWorld(t)
	c.Look(t.Context())
	require.Equal(t, []domain.CheckNote{{V: 1, What: "checked", Through: 2}}, w.sent)
	require.Equal(t, []string{"cleared vor.check.failed"}, w.alerts)
	require.False(t, w.locked)
	c.Look(t.Context())
	require.Equal(t, 1, w.walks, "the entry is on its way")

	w.entered[domain.CheckedName] = domain.Entered{Value: "2 0", Block: 2}
	w.clock.Add(23 * time.Hour)
	c.Look(t.Context())
	require.Equal(t, 1, w.walks)
	w.clock.Add(time.Hour)
	w.locked = true
	c.Look(t.Context())
	require.Equal(t, 1, w.walks, "another copy is at it")
	w.locked = false

	delete(w.objects, "two")
	c.Look(t.Context())
	require.Equal(t, 2, w.walks)
	require.EqualValues(t, 1, w.sent[1].Faults)
	require.Equal(t, "raised vor.check.failed", w.alerts[1])
	require.Equal(t, []string{"two"}, w.data["objects"])
	require.NotEqual(t, w.ids[0], w.ids[1])
}

// A check that could not be done or told is done again soon, and raises nothing by itself.
func TestLook_WhatFailsIsDoneAgain(t *testing.T) {
	w, c := newWorld(t)
	w.away = errors.New("away")
	c.Look(t.Context())
	require.Empty(t, w.alerts)
	require.Empty(t, w.sent)
	require.False(t, w.locked)
	w.away, w.queue = nil, errors.New("away")
	c.Look(t.Context())
	require.Equal(t, 1, w.walks)
	w.clock.Add(againAfter)
	c.Look(t.Context())
	require.Equal(t, 2, w.walks)
	w.queue = nil
	w.clock.Add(againAfter)
	c.Look(t.Context())
	require.Len(t, w.sent, 1)
}

// A ledger without a block has nothing to check, and a newest check that cannot be read does not stop the next one.
func TestLook_NothingToCheck(t *testing.T) {
	w, c := newWorld(t)
	w.entered[domain.CheckedName] = domain.Entered{Value: "9 0", Block: 9}
	c.Look(t.Context())
	require.Len(t, w.sent, 1)

	w, c = newWorld(t)
	w.blocks, w.audit = nil, ledger.Audit{}
	c.Look(t.Context())
	require.Empty(t, w.sent)
	require.Empty(t, w.alerts)
}
