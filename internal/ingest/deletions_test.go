package ingest

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/stretchr/testify/require"
)

// ended is the table of the tombstones.
type ended struct {
	mu      sync.Mutex
	applied int64
	rows    []domain.Deletion
	down    bool
}

func (e *ended) Applied(context.Context) (int64, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.down {
		return 0, errDown
	}
	return e.applied, nil
}

func (e *ended) Apply(_ context.Context, from, n int64, found []domain.Deletion) (bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.down {
		return false, errDown
	}
	if e.applied != from {
		return false, nil
	}
	for _, d := range found {
		if !slices.ContainsFunc(e.rows, func(is domain.Deletion) bool { return is.ID == d.ID }) {
			e.rows = append(e.rows, d)
		}
	}
	e.applied = n
	return true, nil
}

func (e *ended) Of(_ context.Context, device, stream string) (out []domain.Deletion, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.down {
		return nil, errDown
	}
	for _, d := range e.rows {
		if d.Device == device && d.Stream == stream {
			out = append(out, d)
		}
	}
	return out, nil
}

func (e *ended) Open(_ context.Context, limit int) (out []domain.Deletion, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.down {
		return nil, errDown
	}
	for _, d := range e.rows {
		if d.Removed.IsZero() && len(out) < limit {
			out = append(out, d)
		}
	}
	return out, nil
}

func (e *ended) Removed(_ context.Context, id string, at time.Time) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.down {
		return errDown
	}
	for i := range e.rows {
		if e.rows[i].ID == id && e.rows[i].Removed.IsZero() {
			e.rows[i].Removed = at
		}
	}
	return nil
}

// taken are the exports whose files are there.
type taken struct {
	mu      sync.Mutex
	rows    []domain.Export
	removed []string
}

func (x *taken) OfStream(_ context.Context, device, stream string) (out []domain.Export, err error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	for _, e := range x.rows {
		if e.Device == device && e.Stream == stream && !slices.Contains(x.removed, e.ID) {
			out = append(out, e)
		}
	}
	return out, nil
}

func (x *taken) Naming(context.Context) (out []domain.Export, err error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	for _, e := range x.rows {
		if e.Evidence != nil && e.Evidence.Identities && !slices.Contains(x.removed, e.ID) {
			out = append(out, e)
		}
	}
	return out, nil
}

func (x *taken) Removed(_ context.Context, id string) error {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.removed = append(x.removed, id)
	return nil
}

// stones gives the tombstones of the ledger, in order.
func (w *world) stones() (out []record.Value) {
	w.t.Helper()
	require.NoError(w.t, w.reader().Blocks(w.t.Context(), 0, func(b *ledger.Block) error {
		for _, e := range b.Entries {
			if e.Kind == ledger.KindTombstone {
				out = append(out, e.Value)
			}
		}
		return nil
	}))
	return out
}

// sender gives the sender of the world as the registry knows it.
func (w *waitingWorld) sender() domain.Sender {
	w.t.Helper()
	is, err := w.c.Own(w.t.Context(), anna, w.device)
	require.NoError(w.t, err)
	return is
}

// sent sends a sealed run of n records and gives its id and the sequence number of its last record.
func (w *waitingWorld) sent(n int) (string, int64) {
	w.t.Helper()
	run := w.d.NewRun(w.t)
	w.d.Add(w.t, run, n)
	last := w.d.Seal(w.t, run)
	took, err := w.c.Take(w.t.Context(), anna, w.sealed(w.d, run, 1, last))
	require.NoError(w.t, err)
	require.EqualValues(w.t, last, took.Seq)
	return run, last
}

// A deletion: the ledger gets one tombstone over the whole stream, the data keys go, and the segments stay as bytes that
// nobody reads. The stream takes nothing more, and the other streams of the sender go on.
func TestDelete_ATombstoneAndTheEndOfTheKeys(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	run, last := w.sent(3)
	other, _ := w.sent(2)
	head := w.head(run)
	segments := w.held()
	require.Len(t, w.store.names("key/"+w.device+"/"+run+"/"), 1)
	file := "export/one/run.jsonl"
	w.store.objects[file] = []byte("content")
	w.taken.rows = []domain.Export{{ID: "exp_one", Device: w.device, Stream: run, Files: []domain.ExportFile{{Key: file}}},
		{ID: "exp_two", Device: w.device, Stream: other}}
	is := w.sender()

	got, err := c.Delete(ctx, ben, is.ID, run, "the customer asked for it")
	require.NoError(t, err)
	require.Equal(t, domain.DeletionRemoved, got.State)
	require.Equal(t, [5]any{is.ID, w.device, run, int64(1), last}, [5]any{got.Sender, got.Device, got.Stream, got.First, got.Last})
	require.Equal(t, domain.CauseRequest, got.Cause)
	require.Equal(t, w.clock.Now().Add(35*24*time.Hour), got.CompleteOn)
	require.True(t, strings.HasPrefix(got.ID, "vdl_"))

	stones := w.stones()
	require.Len(t, stones, 1)
	text := func(name string) string { s, _ := stones[0].Get(name).Text(); return s }
	whole := func(name string) int64 { n, _ := stones[0].Get(name).Whole(); return n }
	require.Equal(t, [4]string{w.device, run, head.Hash.String(), "request"}, [4]string{text("device_id"), text("stream"), text("head"), text("cause")})
	require.Equal(t, [2]int64{1, last}, [2]int64{whole("first"), whole("last")})
	require.Equal(t, got.Said, text("said"))
	require.Equal(t, got.Note, text("note"))
	require.True(t, strings.HasPrefix(got.Note, "vnt_"))
	line, err := stones[0].Canonical()
	require.NoError(t, err)
	require.NotContains(t, string(line), "the customer asked for it", "the reason is beside the chain")
	by, _ := stones[0].Get("by").Get("ref").Text()
	require.Equal(t, got.By, by)
	require.NotEmpty(t, by)

	require.Empty(t, w.store.names("key/"+w.device+"/"+run+"/"), "the data keys are gone")
	require.Len(t, w.store.names("key/"+w.device+"/"+other+"/"), 1, "the key of another stream stays")
	require.Equal(t, segments, w.held(), "the segments stay")
	require.NotContains(t, w.store.objects, file)
	require.Equal(t, []string{"exp_one"}, w.taken.removed)
	event := "evt_" + strings.TrimPrefix(got.ID, "vdl_")
	require.Equal(t, []string{deletedEvent}, w.told.events[event])

	// The stream takes nothing more, and says why.
	w.d.Add(t, run, 2)
	next := w.d.Seal(t, run)
	_, err = c.Take(ctx, anna, w.sealed(w.d, run, last+1, next))
	require.Equal(t, "stream_deleted", codeOf(err))
	heads, _, _, err := c.Heads(ctx, anna, w.device, []string{run, other}, nil)
	require.NoError(t, err)
	require.Equal(t, Head{Stream: run, Deleted: true}, heads[0])
	require.False(t, heads[1].Deleted)
	require.NotZero(t, heads[1].Seq)
	w.d.Add(t, other, 1)
	next = w.d.Seal(t, other)
	_, err = c.Take(ctx, anna, w.sealed(w.d, other, heads[1].Seq+1, next))
	require.NoError(t, err, "another stream of the sender goes on")

	// A second deletion is the first one again: no second tombstone, no second event.
	again, err := c.Delete(ctx, ben, is.ID, run, "once more")
	require.NoError(t, err)
	require.Equal(t, got, again)
	require.Len(t, w.stones(), 1)
	require.Len(t, w.told.events[event], 1)

	// After the days of the copies nothing is left anywhere.
	w.clock.Add(35 * 24 * time.Hour)
	again, err = c.Delete(ctx, ben, is.ID, run, "once more")
	require.NoError(t, err)
	require.Equal(t, domain.DeletionComplete, again.State)
}

func TestDelete_WhatIsNotThere(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	run, _ := w.sent(2)
	is := w.sender()
	for name, ask := range map[string][3]string{
		"a sender that is not there":  {"snd_01JABCDEFGHJKMNPQRSTVWXYZ1", run, "sender_not_found"},
		"a stream without a record":   {is.ID, w.d.NewRun(t), "stream_not_found"},
		"a name that is no stream":    {is.ID, "other", "stream_not_found"},
		"the log without any entries": {is.ID, "install", "stream_not_found"},
	} {
		_, err := c.Delete(ctx, ben, ask[0], ask[1], "a reason")
		require.Equal(t, ask[2], codeOf(err), name)
	}
	require.Empty(t, w.stones())
	require.Empty(t, w.store.names("note/"), "a note that no entry names does not stay")
	require.Len(t, w.store.names("key/"+w.device+"/"+run+"/"), 1)
}

// The table is a copy of the ledger: a row that is lost comes back with the same id, and a key that could not be
// destroyed is destroyed at the next try.
func TestDelete_TheTableIsLostAndAKeyStays(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	run, _ := w.sent(2)
	is := w.sender()
	w.store.keep = "key/"
	got, err := c.Delete(ctx, ben, is.ID, run, "a reason")
	require.NoError(t, err)
	require.Equal(t, domain.DeletionBegun, got.State)
	require.True(t, got.CompleteOn.IsZero(), "no day is named while a key may be in the store")
	require.Len(t, w.store.names("key/"+w.device+"/"+run+"/"), 1)
	event := "evt_" + strings.TrimPrefix(got.ID, "vdl_")
	require.Empty(t, w.told.events[event], "nothing is told before a read finds the keys gone")

	w.ended.mu.Lock()
	w.ended.rows, w.ended.applied = nil, 0
	w.ended.mu.Unlock()
	w.store.keep = ""
	require.NoError(t, c.Deletions.Keep(ctx))
	again, err := c.Delete(ctx, ben, is.ID, run, "a reason")
	require.NoError(t, err)
	require.Equal(t, got.ID, again.ID)
	require.Equal(t, domain.DeletionRemoved, again.State)
	require.Empty(t, w.store.names("key/"+w.device+"/"+run+"/"))
	require.Equal(t, []string{deletedEvent}, w.told.events[event])

	// While the table is away the tombstone still stands: the stream takes nothing.
	w.ended.down = true
	require.Error(t, c.Deletions.Keep(ctx))
	_, err = c.Take(ctx, anna, w.sealed(w.d, run, 1, 4))
	require.Equal(t, "stream_deleted", codeOf(err))
}

// Two copies delete the same stream at once: the ledger has one tombstone.
func TestDelete_OfTwoAtOnceOneCounts(t *testing.T) {
	w := newWaiting(t)
	run, _ := w.sent(2)
	is := w.sender()
	copies := []*copyOf{w.c, w.copy()}
	var both sync.WaitGroup
	out := make([]Deleted, 2)
	errsOf := make([]error, 2)
	for i, c := range copies {
		both.Go(func() { out[i], errsOf[i] = c.Delete(t.Context(), ben, is.ID, run, "a reason") })
	}
	both.Wait()
	require.NoError(t, errsOf[0])
	require.NoError(t, errsOf[1])
	require.Equal(t, out[0].ID, out[1].ID)
	require.Len(t, w.stones(), 1)
	require.Len(t, w.store.names("note/"), 1, "the note of the tombstone stays, and the other goes")
}

// The installation log of a sender is deleted like a run: it ends for good, and the runs of the sender go on.
func TestDelete_TheInstallationLog(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	w.sent(2)
	b, err := installOf(t, w.d, 1, 0, nil)
	require.NoError(t, err)
	took, err := c.Take(ctx, anna, b)
	require.NoError(t, err)
	require.NotZero(t, took.Seq)
	got, err := c.Delete(ctx, ben, w.sender().ID, record.StreamInstall, "a reason")
	require.NoError(t, err)
	require.Equal(t, [3]any{record.StreamInstall, took.Seq, domain.DeletionRemoved}, [3]any{got.Stream, got.Last, got.State})
	require.Empty(t, w.store.names("key/"+w.device+"/"+record.StreamInstall+"/"))

	_, err = c.Take(ctx, anna, b)
	require.Equal(t, "stream_deleted", codeOf(err), "the same entries again")
	// A new run of the sender is taken.
	w.sent(2)
	require.Len(t, w.stones(), 1)
}

// About is the index as it lists the blocks of a stream.
type aboutIndex struct {
	*viaLedger
	lacks int64
	asked int
}

func (x *aboutIndex) About(ctx context.Context, device, stream string) (out []int64, err error) {
	x.asked++
	_, err = x.segments(ctx, device, stream, func(n int64, _ ledger.Entry, _ stretch) error {
		if n != x.lacks {
			out = append(out, n)
		}
		return nil
	})
	return out, err
}

// The index only says where to look: one that lacks a block never hides a segment from the judge.
func TestHistory_TheIndexSparesReading(t *testing.T) {
	w := newWaiting(t)
	run, last := w.sent(2)
	w.d.Add(t, run, 2)
	next := w.d.Seal(t, run)
	took, err := w.c.Take(t.Context(), anna, w.sealed(w.d, run, last+1, next))
	require.NoError(t, err)
	want, err := w.c.history(t.Context(), w.sender(), run)
	require.NoError(t, err)
	require.Len(t, want.spans, 2)
	for _, lacks := range []int64{0, took.Block, took.Block - 1} {
		x := &aboutIndex{viaLedger: &viaLedger{c: w.c}, lacks: lacks}
		w.c.Index = x
		got, err := w.c.history(t.Context(), w.sender(), run)
		require.NoError(t, err)
		require.Equal(t, want, got)
		require.Equal(t, 1, x.asked)
	}
}

// A stream that forked is deleted like any other, and a second deletion is the first one again.
func TestDelete_AStreamThatForked(t *testing.T) {
	s := newSending(t)
	ctx := t.Context()
	_, err := s.c.Take(ctx, anna, batchOf(t, s.d, s.run, 1, 5))
	require.NoError(t, err)
	other, _ := s.log(t, s.run)
	_, err = s.c.Take(ctx, anna, batchOf(t, other, s.run, 1, 5))
	require.Equal(t, "stream_fork", codeOf(err))
	got, err := s.c.Delete(ctx, ben, s.is.ID, s.run, "a reason")
	require.NoError(t, err)
	require.EqualValues(t, 5, got.Last)
	again, err := s.c.Delete(ctx, ben, s.is.ID, s.run, "a reason")
	require.NoError(t, err)
	require.Equal(t, got.ID, again.ID)
	require.Len(t, s.w.stones(), 1)
	_, err = s.c.Take(ctx, anna, batchOf(t, s.d, s.run, 1, 5))
	require.Equal(t, "stream_deleted", codeOf(err))
}
