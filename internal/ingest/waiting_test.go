package ingest

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/vor/internal/apitest"
	"github.com/iRavenIO/vor/internal/segment"
)

// waitingWorld is a copy with an approved sender of anna and the log of that sender.
type waitingWorld struct {
	*world
	c      *copyOf
	d      *apitest.Sender
	device string
	// owner is the reference of the sender's owner.
	owner string
}

func newWaiting(t *testing.T) *waitingWorld {
	w := newWorld(t)
	c := w.copy()
	is := w.enrol(c, anna, 1)
	_, err := c.Approve(t.Context(), ben, is.ID, "", "")
	require.NoError(t, err)
	return &waitingWorld{world: w, c: c, d: apitest.NewSender(t, is.DeviceID, 11), device: is.DeviceID, owner: is.Owner}
}

// unsealed is the stretch of a run without any seal, and sealed the stretch with the seals that claim a record of it.
func (w *waitingWorld) unsealed(d *apitest.Sender, run string, first, last int64) Batch {
	w.t.Helper()
	records, _ := d.Lines(w.t, run, first, last)
	b, err := ReadBatch(apitest.Body(d.Device, run, first, records, nil), mostBytes)
	require.NoError(w.t, err)
	return b
}

func (w *waitingWorld) sealed(d *apitest.Sender, run string, first, last int64) Batch {
	w.t.Helper()
	b, err := ReadBatch(d.Batch(w.t, run, first, last), mostBytes)
	require.NoError(w.t, err)
	return b
}

func (w *waitingWorld) waiting() []string { return w.store.names("wait/") }
func (w *waitingWorld) held() []string    { return w.store.names("seg/") }

func (w *waitingWorld) head(run string) Head {
	w.t.Helper()
	heads, _, _, err := w.c.Heads(w.t.Context(), anna, w.device, []string{run}, nil)
	require.NoError(w.t, err)
	return heads[0]
}

// named gives the objects that the entries of a receipt name, after the check that each is in the store under seg/.
func (w *waitingWorld) named(took Taken) []string {
	w.t.Helper()
	require.NotNil(w.t, took.Receipt)
	var out []string
	for _, line := range took.Receipt.Entries {
		entry, err := record.Read([]byte(line))
		require.NoError(w.t, err)
		object, _ := entry.Get("object").Text()
		require.True(w.t, strings.HasPrefix(object, "seg/"), object)
		require.Contains(w.t, w.held(), object)
		out = append(out, object)
	}
	return out
}

func detailsOf(t *testing.T, err error) map[string]any {
	t.Helper()
	var e *errs.Error
	require.ErrorAs(t, err, &e)
	return e.Details
}

// A stretch between two seals that is longer than a batch: every part waits without a receipt, and the part with the seal
// gives one receipt for all.
func TestWaiting_AStretchInParts(t *testing.T) {
	w := newWaiting(t)
	c, d, ctx := w.c, w.d, t.Context()
	run := d.NewRun(t)
	d.Add(t, run, 30)
	last := d.Seal(t, run)
	require.EqualValues(t, 32, last)
	records, _ := d.Lines(t, run, 1, last)

	took, err := c.Take(ctx, anna, w.unsealed(d, run, 1, 10))
	require.NoError(t, err)
	require.Equal(t, Taken{Stream: run, Waiting: 10}, took)
	require.Len(t, w.waiting(), 1)
	require.Empty(t, w.held(), "the ledger holds nothing of the stretch")
	require.Equal(t, Head{Stream: run, Waiting: 10}, w.head(run))

	// The answer was lost and the part comes again: it waits already.
	took, err = c.Take(ctx, anna, w.unsealed(d, run, 1, 10))
	require.NoError(t, err)
	require.Equal(t, 10, took.Waiting)
	require.Len(t, w.waiting(), 1)

	// A part that follows nothing that is held or waits.
	_, err = c.Take(ctx, anna, w.unsealed(d, run, 21, 30))
	require.Equal(t, "stream_gap", codeOf(err))
	require.Equal(t, map[string]any{"have": map[string]any{"seq": int64(0), "waiting": int64(10)}}, detailsOf(t, err))
	_, err = c.Take(ctx, anna, w.sealed(d, run, 21, 32))
	require.Equal(t, "stream_gap", codeOf(err), "the seal does not help over a gap")
	// A part that begins inside what waits, and not where a waiting segment ends.
	_, err = c.Take(ctx, anna, w.unsealed(d, run, 6, 12))
	require.Equal(t, "stream_gap", codeOf(err))

	took, err = c.Take(ctx, anna, w.unsealed(d, run, 11, 20))
	require.NoError(t, err)
	require.Equal(t, Taken{Stream: run, Waiting: 10}, took)
	require.EqualValues(t, 20, w.head(run).Waiting)

	// Another log of the same device says other things of the same records. No seal says which is right: both wait.
	other := apitest.NewSender(t, w.device, 11)
	other.Run(t, run)
	other.Add(t, run, 30)
	took, err = c.Take(ctx, anna, w.unsealed(other, run, 1, 10))
	require.NoError(t, err)
	require.Equal(t, 10, took.Waiting)
	took, err = c.Take(ctx, anna, w.unsealed(other, run, 11, 20))
	require.NoError(t, err)
	require.Equal(t, 10, took.Waiting)
	require.Len(t, w.waiting(), 4)
	// A part of the other log does not follow the waiting records of this one.
	mixed := w.unsealed(other, run, 21, 25)
	require.Len(t, w.waiting(), 4)
	_, err = c.Take(ctx, anna, mixed)
	require.NoError(t, err, "it follows the other log's own records")
	require.Len(t, w.waiting(), 5)

	// The part with the seal: one receipt for the whole stretch, in one block.
	took, err = c.Take(ctx, anna, w.sealed(d, run, 21, 32))
	require.NoError(t, err)
	require.Equal(t, Taken{Stream: run, Accepted: 12, Seq: 32, Hash: record.HashOf(records[31]), Block: took.Block, Receipt: took.Receipt}, took)
	require.Len(t, w.named(took), 3)
	for i, want := range [][2]int64{{1, 10}, {11, 20}, {21, 32}} {
		entry, err := record.Read([]byte(took.Receipt.Entries[i]))
		require.NoError(t, err)
		first, _ := entry.Get("first").Whole()
		end, _ := entry.Get("last").Whole()
		sealSeq, _ := entry.Get("seal_seq").Whole()
		require.Equal(t, want, [2]int64{first, end})
		require.EqualValues(t, 32, sealSeq)
	}
	require.Len(t, w.held(), 3)
	require.Len(t, w.waiting(), 3, "what the seal decided against is left to its age")
	require.Equal(t, Head{Stream: run, Seq: 32, Hash: took.Hash, Block: took.Block}, w.head(run))
	require.Zero(t, c.Orphans())

	// What was written anew reads back as the same records, with the seals in the last segment.
	stream := segment.Stream{Owner: w.owner, Device: w.device, ID: run}
	store := c.Segments.(*segment.Store)
	var got [][]byte
	for i, line := range took.Receipt.Entries {
		entry, err := record.Read([]byte(line))
		require.NoError(t, err)
		object, _ := entry.Get("object").Text()
		key, _ := entry.Get("key").Text()
		content, err := store.Read(ctx, stream, object, key)
		require.NoError(t, err)
		got = append(got, content.Records...)
		require.Equal(t, i == 2, len(content.Seals) > 0)
	}
	require.Equal(t, records, got)

	// Records behind the seal of a batch wait, and the next seal brings them in.
	d.Add(t, run, 5)
	require.EqualValues(t, 38, d.Seal(t, run))
	d.Add(t, run, 4)
	took, err = c.Take(ctx, anna, w.sealed(d, run, 33, 42))
	require.NoError(t, err)
	require.Equal(t, 6, took.Accepted)
	require.Equal(t, 4, took.Waiting)
	require.EqualValues(t, 38, took.Seq)
	require.Len(t, w.named(took), 1)
	require.Equal(t, Head{Stream: run, Seq: 38, Hash: took.Hash, Block: took.Block, Waiting: 42}, w.head(run))
	require.EqualValues(t, 43, d.Seal(t, run))
	took, err = c.Take(ctx, anna, w.sealed(d, run, 43, 43))
	require.NoError(t, err)
	require.Equal(t, 1, took.Accepted)
	require.EqualValues(t, 43, took.Seq)
	require.Len(t, w.named(took), 2)
	require.Len(t, w.waiting(), 3)

	// The seal comes after its record: the record waits, and the seal alone in the next batch covers what waits.
	d.Add(t, run, 3)
	require.EqualValues(t, 47, d.Seal(t, run))
	d.Add(t, run, 2)
	took, err = c.Take(ctx, anna, w.unsealed(d, run, 44, 47))
	require.NoError(t, err)
	require.Equal(t, 4, took.Waiting)
	require.Nil(t, took.Receipt)
	require.EqualValues(t, 43, took.Seq)
	after, _ := d.Lines(t, run, 48, 49)
	_, seals := d.Lines(t, run, 47, 47)
	require.NotEmpty(t, seals)
	behind, err := ReadBatch(apitest.Body(d.Device, run, 48, after, seals), mostBytes)
	require.NoError(t, err)
	took, err = c.Take(ctx, anna, behind)
	require.NoError(t, err)
	require.Zero(t, took.Accepted)
	require.Equal(t, 2, took.Waiting)
	require.EqualValues(t, 47, took.Seq)
	require.Len(t, w.named(took), 1)
	require.Equal(t, Head{Stream: run, Seq: 47, Hash: took.Hash, Block: took.Block, Waiting: 49}, w.head(run))
	require.Zero(t, c.Orphans())
}

// The limits of what may wait: for one stream, and for one sender over all its streams. Another sender goes on.
func TestWaiting_TheLimits(t *testing.T) {
	w := newWaiting(t)
	c, d, ctx := w.c, w.d, t.Context()
	c.MaxWaiting = func() int64 { return 64 << 10 }
	c.MaxWaitingSender = func() int64 { return 1 << 20 }
	second := w.enrol(c, anna, 2)
	_, err := c.Approve(ctx, ben, second.ID, "", "")
	require.NoError(t, err)
	d2 := apitest.NewSender(t, second.DeviceID, 12)

	// 50 streams of 30 KiB each without a seal: the sender's limit of 1 MiB refuses them from about the 35th on.
	refused := 0
	for i := range 50 {
		run := d.NewRun(t)
		d.AddOf(t, run, 15, 1600)
		part := w.unsealed(d, run, 1, 16)
		require.InDelta(t, 30<<10, sizeOf(part.Records), 3<<10)
		_, err := c.Take(ctx, anna, part)
		if err != nil {
			require.Equal(t, "batch_too_large", codeOf(err), i)
			require.Equal(t, map[string]any{"reason": "waiting"}, detailsOf(t, err))
			refused++
			continue
		}
		require.Zero(t, refused, "after the first refusal every new stream is refused")
		if i%100 == 99 {
			w.clock.Add(time.Minute)
		}
	}
	require.InDelta(t, 16, refused, 3)
	before := len(w.waiting())
	require.Equal(t, 50-refused, before)

	// Another sender of the same owner goes on, up to the limit of one stream.
	run := d2.NewRun(t)
	d2.AddOf(t, run, 40, 1600)
	took, err := c.Take(ctx, anna, w.unsealed(d2, run, 1, 16))
	require.NoError(t, err)
	require.Equal(t, 16, took.Waiting)
	_, err = c.Take(ctx, anna, w.unsealed(d2, run, 17, 32))
	require.NoError(t, err)
	_, err = c.Take(ctx, anna, w.unsealed(d2, run, 33, 41))
	require.Equal(t, "batch_too_large", codeOf(err))
	require.Equal(t, map[string]any{"reason": "waiting"}, detailsOf(t, err))
	require.Len(t, w.waiting(), before+2)

	// The seal frees what waited: the records behind it may wait again.
	require.EqualValues(t, 42, d2.Seal(t, run))
	took, err = c.Take(ctx, anna, w.sealed(d2, run, 33, 42))
	require.NoError(t, err)
	require.Equal(t, 10, took.Accepted)
	require.Len(t, w.named(took), 3)
	require.Len(t, w.waiting(), before)
}

// The waiting segments of a stream are removed while the batch with their seal is taken, 1,000 times. Each time there is
// either one receipt for all, with every named object in the store, or a gap. Never an entry without its object.
func TestWaiting_RemovedWhileTheSealComes(t *testing.T) {
	w := newWaiting(t)
	c, d, ctx := w.c, w.d, t.Context()
	run := d.NewRun(t)
	first := int64(1)
	remove := func() {
		for _, object := range w.waiting() {
			require.NoError(t, c.Segments.Remove(context.Background(), object))
		}
	}
	receipts, gaps := 0, 0
	for i := range 1000 {
		w.clock.Add(time.Minute)
		d.Add(t, run, 2)
		last := d.Seal(t, run)
		mid := last - 1
		_, err := c.Take(ctx, anna, w.unsealed(d, run, first, mid))
		require.NoError(t, err)
		require.Len(t, w.waiting(), 1)
		// The remover comes when the waiting segments were found, when they were written anew, or not at all.
		at := []string{"found", "copied", ""}[i%3]
		c.Between = func(step string) {
			if step == at {
				remove()
			}
		}
		took, err := c.Take(ctx, anna, w.sealed(d, run, last, last))
		c.Between = nil
		if at == "found" {
			require.Equal(t, "stream_gap", codeOf(err), i)
			require.Equal(t, map[string]any{"have": w.have(run)}, detailsOf(t, err), "the gap names what is there now")
			gaps++
			// The sender still holds the records: it sends the stretch from the held head again.
			took, err = c.Take(ctx, anna, w.sealed(d, run, first, last))
			require.NoError(t, err)
			require.Len(t, w.named(took), 1)
		} else {
			require.NoError(t, err, i)
			require.Len(t, w.named(took), 2)
			receipts++
		}
		require.Equal(t, last, took.Seq)
		require.Empty(t, w.waiting(), "after the receipt nothing of the stretch waits")
		first = last + 1
	}
	require.Equal(t, 334, gaps)
	require.Equal(t, 666, receipts)
	require.Equal(t, first-1, w.head(run).Seq)
	// A segment that was written anew before the gap was found would be an orphan: the segments are found first.
	require.Zero(t, c.Orphans())
}

// have is what a gap names for a stream with nothing waiting.
func (w *waitingWorld) have(run string) map[string]any {
	h := w.head(run)
	out := map[string]any{"seq": h.Seq, "waiting": h.Waiting}
	if h.Seq > 0 {
		out["hash"] = h.Hash.String()
	}
	return out
}

// A waiting segment that was removed after it was found and before it was read again: a gap, and what was written anew
// before it is counted as orphans.
func TestWaiting_RemovedBetweenTheTwoReads(t *testing.T) {
	w := newWaiting(t)
	c, d, ctx := w.c, w.d, t.Context()
	run := d.NewRun(t)
	d.Add(t, run, 8)
	last := d.Seal(t, run)
	_, err := c.Take(ctx, anna, w.unsealed(d, run, 1, 4))
	require.NoError(t, err)
	_, err = c.Take(ctx, anna, w.unsealed(d, run, 5, 8))
	require.NoError(t, err)
	waits := w.waiting()
	require.Len(t, waits, 2)
	c.Between = func(step string) {
		if step == "found" {
			require.NoError(t, c.Segments.Remove(context.Background(), waits[1]))
		}
	}
	_, err = c.Take(ctx, anna, w.sealed(d, run, 9, last))
	require.Equal(t, "stream_gap", codeOf(err))
	require.EqualValues(t, 1, c.Orphans())
	require.Len(t, w.held(), 1)
	require.Zero(t, w.head(run).Seq)
	c.Between = nil

	// An object under wait/ that is no segment is as good as not there.
	w.store.objects[waits[1]] = []byte("not a segment")
	_, err = c.Take(ctx, anna, w.sealed(d, run, 9, last))
	require.Equal(t, "stream_gap", codeOf(err))
	require.Equal(t, map[string]any{"have": map[string]any{"seq": int64(0), "waiting": int64(8)}}, detailsOf(t, err), "the names alone say 8")
	delete(w.store.objects, waits[1])
	took, err := c.Take(ctx, anna, w.sealed(d, run, 5, last))
	require.NoError(t, err)
	require.Len(t, w.named(took), 2)
	require.Equal(t, last, w.head(run).Seq)
}

// A waiting segment older than seven days is removed. A segment that an entry names never is.
func TestSweep(t *testing.T) {
	w := newWaiting(t)
	c, d, ctx := w.c, w.d, t.Context()
	run := d.NewRun(t)
	d.Add(t, run, 3)
	last := d.Seal(t, run)
	d.Add(t, run, 2)
	took, err := c.Take(ctx, anna, w.sealed(d, run, 1, last+2))
	require.NoError(t, err)
	require.Equal(t, 2, took.Waiting)
	held := w.held()
	require.Len(t, held, 1)
	require.Len(t, w.waiting(), 1)

	w.clock.Add(waitFor - time.Second)
	c.Sweep(ctx)
	require.Len(t, w.waiting(), 1)
	require.Zero(t, c.Aged())
	w.clock.Add(2 * time.Second)
	c.Sweep(ctx)
	require.Empty(t, w.waiting())
	require.EqualValues(t, 1, c.Aged())
	w.clock.Add(100 * waitFor)
	c.Sweep(ctx)
	require.Equal(t, held, w.held())
	require.EqualValues(t, 1, c.Aged())
	require.Equal(t, Head{Stream: run, Seq: last, Hash: took.Hash, Block: took.Block}, w.head(run))

	// The sender still holds the records that aged out, and sends them again.
	require.EqualValues(t, last+3, d.Seal(t, run))
	took, err = c.Take(ctx, anna, w.sealed(d, run, last+1, last+3))
	require.NoError(t, err)
	require.Equal(t, 3, took.Accepted)
}

func TestReach(t *testing.T) {
	seg := func(first, last int64) segment.Waited { return segment.Waited{First: first, Last: last} }
	all := []segment.Waited{seg(11, 20), seg(1, 4), seg(6, 10), seg(6, 8), seg(9, 10), seg(30, 40), seg(21, 22), seg(5, 5)}
	require.Equal(t, []segment.Waited{seg(6, 8), seg(6, 10), seg(9, 10), seg(11, 20), seg(21, 22), seg(30, 40)}, above(all, 5))
	require.EqualValues(t, 22, reach(above(all, 5), 5))
	require.EqualValues(t, 22, reach(above(all, 0), 0))
	require.EqualValues(t, 7, reach(above(all, 7), 7), "nothing begins at 8")
	require.EqualValues(t, 40, reach(above(all, 29), 29))
	require.Zero(t, waitingTo(above(all, 7), 7))
	require.EqualValues(t, 22, waitingTo(above(all, 5), 5))
	require.Zero(t, reach(nil, 0))
}
