package ingest

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	timecheck "github.com/iRavenIO/vor/internal/clock"
	"github.com/iRavenIO/vor/internal/ledger"
)

// readings gives the reading that a test set.
type readings struct{ now timecheck.Reading }

func (r *readings) Measure(context.Context) timecheck.Reading { return r.now }

// clockChain keeps what was appended, after the check that the ledger makes of the form.
type clockChain struct {
	lines []string
	down  bool
}

func (e *clockChain) Append(_ context.Context, values ...record.Value) (*ledger.Receipt, error) {
	if e.down {
		return nil, ledger.ErrDropped
	}
	for _, v := range values {
		entry, err := ledger.NewEntry(v)
		if err != nil || !entry.Known() {
			return nil, ledger.ErrRefused
		}
		e.lines = append(e.lines, string(entry.Line))
	}
	return &ledger.Receipt{}, nil
}

func TestClockWatch(t *testing.T) {
	w := newWorld(t)
	sources, chain := &readings{}, &clockChain{}
	watch := &ClockWatch{Sources: sources, Chain: chain, Alerts: w.told, Clock: w.clock}
	ctx := t.Context()
	read := func(state string, set int, offsets ...time.Duration) {
		r := timecheck.Reading{State: state, Set: set}
		for i, o := range offsets {
			r.Sources = append(r.Sources, timecheck.Source{Name: []string{"a.test", "b.test"}[i], Offset: o})
			r.Offset = o
		}
		sources.now = r
	}
	const unknown = `{"kind":"clock","sources":[],"state":"unknown"}`

	// No source is set: unknown, at the start and once a day, and never an alert.
	read(timecheck.Unknown, 0)
	watch.Look(ctx)
	require.Equal(t, []string{unknown}, chain.lines)
	w.clock.Add(23 * time.Hour)
	watch.Look(ctx)
	require.Len(t, chain.lines, 1)
	w.clock.Add(time.Hour)
	watch.Look(ctx)
	require.Equal(t, []string{unknown, unknown}, chain.lines)
	require.Empty(t, w.told.on)

	// A source 3 seconds ahead: an entry off and the alert.
	read(timecheck.Off, 1, 3*time.Second)
	watch.Look(ctx)
	require.Equal(t, `{"kind":"clock","sources":[{"name":"a.test","offset_us":3000000}],"state":"off"}`, chain.lines[2])
	require.Equal(t, map[string]any{"offset_ms": int64(3000)}, w.told.on[ClockOffAlert])
	watch.Look(ctx)
	require.Len(t, chain.lines, 3, "the same state gives no entry")
	require.Equal(t, 1, w.told.raised[ClockOffAlert])

	// Back in line: synced, and the alert ends. A source behind has an offset below 0.
	read(timecheck.Synced, 2, -1500*time.Microsecond, 200*time.Microsecond)
	watch.Look(ctx)
	require.Equal(t, `{"kind":"clock","sources":[{"name":"a.test","offset_us":-1500},{"name":"b.test","offset_us":200}],"state":"synced"}`, chain.lines[3])
	require.NotContains(t, w.told.on, ClockOffAlert)

	// The sources stop answering: unknown at once, and the alert after an hour of it.
	read(timecheck.Unknown, 2)
	watch.Look(ctx)
	require.Equal(t, unknown, chain.lines[4])
	require.NotContains(t, w.told.on, ClockUnknownAlert)
	w.clock.Add(59 * time.Minute)
	watch.Look(ctx)
	require.NotContains(t, w.told.on, ClockUnknownAlert)
	w.clock.Add(time.Minute)
	watch.Look(ctx)
	require.Equal(t, map[string]any{"sources": 2}, w.told.on[ClockUnknownAlert])
	require.Len(t, chain.lines, 5)
	read(timecheck.Synced, 2, 0, 0)
	watch.Look(ctx)
	require.NotContains(t, w.told.on, ClockUnknownAlert)
	require.Len(t, chain.lines, 6)

	// The ledger does not take the entry: it is written at the next look.
	chain.down = true
	read(timecheck.Off, 1, -2*time.Second)
	watch.Look(ctx)
	require.Len(t, chain.lines, 6)
	require.Contains(t, w.told.on, ClockOffAlert, "the alert does not wait for the entry")
	chain.down = false
	watch.Look(ctx)
	require.Equal(t, `{"kind":"clock","sources":[{"name":"a.test","offset_us":-2000000}],"state":"off"}`, chain.lines[6])

	// The end of an alert that could not be told is told at the next look.
	w.told.stuck = 1
	read(timecheck.Synced, 1, 0)
	watch.Look(ctx)
	require.Contains(t, w.told.on, ClockOffAlert)
	watch.Look(ctx)
	require.NotContains(t, w.told.on, ClockOffAlert)
}
