//go:build integration

package app

import (
	"context"
	"encoding/hex"
	"fmt"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/ch"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/vor/internal/index"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/segment"
	"github.com/iRavenIO/vor/internal/store"
)

// indexed is the index of the stack, with an indexer over the ledger and the segments of a copy.
type indexed struct {
	rows    *store.Index
	indexer *index.Indexer
	clock   *testkit.FakeClock
	// away sends every statement to an address where no trace store answers.
	away atomic.Bool
}

func (c *sendingCopy) index(t *testing.T) *indexed {
	t.Helper()
	conn := c.stack.ClickHouse("default")
	x := &indexed{clock: testkit.Clock(time.Now())}
	x.rows = &store.Index{In: c.stack.Name(), Tenant: c.stack.Tenant, Conn: func(context.Context) (store.Trace, error) {
		if x.away.Load() {
			nobody, err := ch.Open(ch.Config{Address: "127.0.0.1:9", User: c.stack.Var("DEV_TRACE_STORE_USER")})
			if err != nil {
				return nil, err
			}
			t.Cleanup(func() { _ = nobody.Close() })
			return nobody, nil
		}
		return conn, nil
	}}
	// Another test may have left rows of this ledger.
	require.NoError(t, x.rows.Empty(t.Context()))
	p := c.inside(t)
	x.indexer = index.New(index.Options{Chain: c.reader, Rows: x.rows, Alerts: c.alerts, Clock: x.clock,
		Segments: segment.New(segment.Options{Sealed: c.objects, Working: c.objects, Sealer: p.sealer, Clock: clock.System{}, Tenant: c.stack.Tenant}),
		Owners:   &owners{rows: &store.Senders{DB: c.db, Tenant: c.stack.Tenant, Clock: clock.System{}}}})
	return x
}

// tables gives every row of the five tables as text.
func (x *indexed) tables(t *testing.T) map[string][]string {
	t.Helper()
	out := map[string][]string{}
	for _, table := range store.IndexTables {
		rows, err := x.rows.Dump(t.Context(), table)
		require.NoError(t, err, table)
		out[table] = rows
	}
	return out
}

// blocks gives the number of the newest block and how many entries the ledger has.
func (s *sending) blocks(t *testing.T) (top int64, entries int) {
	t.Helper()
	require.NoError(t, s.reader.Blocks(t.Context(), 0, func(b *ledger.Block) error {
		top, entries = b.N, entries+len(b.Entries)
		return nil
	}))
	return top, entries
}

func (a *alerted) stands(key string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, on := a.on[key]
	return on
}

func TestIndex_ARunAndItsRebuild(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	owner, _, admin := s.tokens(t)
	d := c.device(t, owner, admin, deviceOne, 1)
	x := c.index(t)
	ctx := t.Context()

	run := d.NewRun(t)
	send := func(n int, upto int64) {
		t.Helper()
		first := c.stands(t, owner, deviceOne, run) + 1
		d.Add(t, run, n)
		require.Equal(t, upto, d.Seal(t, run))
		status, answer, _ := c.post(t, owner, d.Batch(t, run, first, upto))
		require.Equal(t, 200, status, answer)
		require.NotEmpty(t, answer["receipt"])
	}
	send(3, 5)
	send(2, 8)

	// No command is sent in this test: the sweep alone brings the index up to the ledger.
	require.NoError(t, x.indexer.Sweep(ctx))
	top, entries := s.blocks(t)
	reached, err := x.rows.Reached(ctx)
	require.NoError(t, err)
	require.Equal(t, top, reached)

	holds := func(upto int64) map[string][]string {
		t.Helper()
		got := x.tables(t)
		top, entries := s.blocks(t)
		require.Len(t, got["records"], int(upto))
		require.Len(t, got["segments"], len(s.segments(t, run)))
		require.Len(t, got["ledger"], entries)
		require.Equal(t, fmt.Sprintf("%d", top), strings.Fields(got["ledger"][len(got["ledger"])-1])[0])
		lines, _ := d.Lines(t, run, 1, upto)
		for i, line := range lines {
			is := strings.Split(got["records"][i], " ")
			require.Len(t, is, 10, got["records"][i])
			hash := record.HashOf(line)
			require.Equal(t, []string{deviceOne, run, fmt.Sprint(i + 1), strings.ToUpper(hex.EncodeToString(hash[:16]))}, is[:4])
			r, err := record.Read(line)
			require.NoError(t, err)
			ts, _ := r.Get("ts").Whole()
			kind, _ := r.Get("kind").Text()
			require.Equal(t, []string{fmt.Sprint(ts), kind}, is[4:6])
			require.NotEmpty(t, kind)
			// No column holds what a record says.
			if summary, _ := r.Get("summary").Text(); summary != "" {
				for table, rows := range got {
					require.NotContains(t, strings.Join(rows, "\n"), summary, table)
				}
			}
		}
		var stream []string
		for _, row := range got["streams"] {
			if strings.HasPrefix(row, deviceOne+" "+run+" ") {
				stream = append(stream, row)
			}
		}
		require.Len(t, stream, 1)
		require.True(t, strings.HasSuffix(stream[0], fmt.Sprintf(" %d %d open", upto, upto)), stream[0])
		first, _ := record.Read(lines[0])
		began, _ := first.Get("ts").Whole()
		require.Equal(t, fmt.Sprint(began), strings.Fields(stream[0])[2])
		return got
	}
	before := holds(8)
	require.Greater(t, entries, 2)

	// Where the newest segment of the run is, as the head of a stream is looked up.
	segments := s.segments(t, run)
	block, upto, found, err := x.rows.Newest(ctx, deviceOne, run)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, top, upto)
	require.Len(t, segments, 2)
	var holder int64
	require.NoError(t, s.reader.Blocks(ctx, 0, func(b *ledger.Block) error {
		for _, e := range b.Entries {
			if name, _ := e.Value.Get("stream").Text(); e.Kind == ledger.KindSegment && name == run {
				holder = b.N
			}
		}
		return nil
	}))
	require.Equal(t, holder, block)
	_, _, found, err = x.rows.Newest(ctx, deviceTwo, run)
	require.NoError(t, err)
	require.False(t, found)

	// A second time changes nothing: neither the sweep, nor every block written again.
	require.NoError(t, x.indexer.Sweep(ctx))
	require.Equal(t, before, x.tables(t))
	again := index.New(index.Options{Chain: s.reader, Rows: fromTheFirst{x.rows}, Alerts: s.alerts, Clock: x.clock,
		Segments: segment.New(segment.Options{Sealed: c.objects, Working: c.objects, Sealer: s.inside(t).sealer, Clock: clock.System{}, Tenant: s.stack.Tenant}),
		Owners:   &owners{rows: &store.Senders{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}}}})
	require.NoError(t, again.Sweep(ctx))
	require.Equal(t, before, x.tables(t))

	// The trace store does not answer: batches are taken and receipts given. After five minutes the alert stands.
	x.away.Store(true)
	send(2, 11)
	require.Error(t, x.indexer.Sweep(ctx))
	require.False(t, s.alerts.stands(index.BehindAlert))
	x.clock.Add(5 * time.Minute)
	require.Error(t, x.indexer.Sweep(ctx))
	require.True(t, s.alerts.stands(index.BehindAlert))
	x.away.Store(false)
	require.Equal(t, before, x.tables(t), "nothing of the new batch is in the index yet")
	require.NoError(t, x.indexer.Sweep(ctx))
	require.False(t, s.alerts.stands(index.BehindAlert))
	before = holds(11)

	// vor reindex empties the tables and builds them again: every table is what it was.
	cmd := exec.Command(s.program, "reindex")
	cmd.Env = s.env
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, string(out))
	require.Contains(t, string(out), "index.built")
	require.Equal(t, before, x.tables(t))
	s.noSecretIn(t, string(out))

	// Emptied, the index has reached nothing, and the next sweep builds it from the first block.
	require.NoError(t, x.rows.Empty(ctx))
	for table, rows := range x.tables(t) {
		require.Empty(t, rows, table)
	}
	reached, err = x.rows.Reached(ctx)
	require.NoError(t, err)
	require.Zero(t, reached)
	require.NoError(t, x.indexer.Sweep(ctx))
	require.Equal(t, before, x.tables(t))
}

// fromTheFirst is an index that says it has reached nothing, so every block is written again.
type fromTheFirst struct{ *store.Index }

func (fromTheFirst) Reached(context.Context) (int64, error) { return 0, nil }

// A segment whose object is gone is in the index, and its records are not: the index goes on.
func TestIndex_ASegmentThatCannotBeOpened(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	owner, _, admin := s.tokens(t)
	d := c.device(t, owner, admin, deviceOne, 1)
	x := c.index(t)
	ctx := t.Context()
	run := d.NewRun(t)
	d.Add(t, run, 3)
	require.EqualValues(t, 5, d.Seal(t, run))
	status, answer, _ := c.post(t, owner, d.Batch(t, run, 1, 5))
	require.Equal(t, 200, status, answer)
	d.Add(t, run, 2)
	require.EqualValues(t, 8, d.Seal(t, run))
	status, answer, _ = c.post(t, owner, d.Batch(t, run, 6, 8))
	require.Equal(t, 200, status, answer)

	segments := s.segments(t, run)
	require.Len(t, segments, 2)
	object, _ := segments[0].Get("object").Text()
	require.NoError(t, c.objects.Delete(ctx, object))
	require.NoError(t, x.indexer.Sweep(ctx))
	got := x.tables(t)
	require.Len(t, got["segments"], 2)
	require.Len(t, got["records"], 3)
	require.EqualValues(t, 1, x.indexer.Unread())
	top, _ := s.blocks(t)
	reached, err := x.rows.Reached(ctx)
	require.NoError(t, err)
	require.Equal(t, top, reached)
	require.False(t, s.alerts.stands(index.BehindAlert))
}
