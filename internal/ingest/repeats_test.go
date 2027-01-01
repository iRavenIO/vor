package ingest

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/apitest"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/segment"
)

// viaLedger is an index that is as far as the ledger of its copy: it reads the blocks and the segments when it is asked.
type viaLedger struct {
	c *copyOf
	// away is an index that does not answer, behind how many blocks it lacks, lacks the records that it has not, and
	// lies what it says instead of the truth.
	away   bool
	behind int64
	lacks  map[int64]bool
	lies   map[int64][16]byte
}

// segments gives each entry of a segment of the stream with its block.
func (x *viaLedger) segments(ctx context.Context, device, stream string, each func(n int64, e ledger.Entry, is stretch) error) (top int64, err error) {
	if x.away {
		return 0, errors.New("the index does not answer")
	}
	top, _, _ = x.c.Registry.heads.newest()
	top -= x.behind
	for n := int64(1); n <= top; n++ {
		b, err := x.c.Registry.heads.chain.Block(ctx, n)
		if err != nil {
			return 0, err
		}
		for _, e := range b.Entries {
			if id, is := stretchOf(e); e.Kind == ledger.KindSegment && id == (streamID{device, stream}) {
				if err := each(n, e, is); err != nil {
					return 0, err
				}
			}
		}
	}
	return top, nil
}

func (x *viaLedger) Newest(ctx context.Context, device, stream string) (block, reached int64, found bool, err error) {
	reached, err = x.segments(ctx, device, stream, func(n int64, _ ledger.Entry, _ stretch) error { block, found = n, true; return nil })
	return block, reached, found, err
}

func (x *viaLedger) Held(ctx context.Context, device, stream string, first, last int64) (map[int64][16]byte, int64, error) {
	now, err := x.c.current(ctx)
	if err != nil {
		return nil, 0, err
	}
	sender, _ := now.device(device)
	out := map[int64][16]byte{}
	reached, err := x.segments(ctx, device, stream, func(_ int64, e ledger.Entry, is stretch) error {
		if is.last < first || is.first > last {
			return nil
		}
		object, _ := e.Value.Get("object").Text()
		key, _ := e.Value.Get("key").Text()
		c, err := x.c.Segments.Read(ctx, segment.Stream{Owner: sender.Owner, Device: device, ID: stream}, object, key)
		if err != nil {
			return err
		}
		for i, line := range c.Records {
			seq := c.First + int64(i)
			if seq < first || seq > last || x.lacks[seq] {
				continue
			}
			hash := record.HashOf(line)
			var is [16]byte
			copy(is[:], hash[:])
			if lie, ok := x.lies[seq]; ok {
				is = lie
			}
			out[seq] = is
		}
		return nil
	})
	return out, reached, err
}

func (x *viaLedger) Covering(ctx context.Context, device, stream string, seq int64) (block int64, object string, found bool, err error) {
	_, err = x.segments(ctx, device, stream, func(n int64, e ledger.Entry, is stretch) error {
		if is.first <= seq && seq <= is.last {
			block, found = n, true
			object, _ = e.Value.Get("object").Text()
		}
		return nil
	})
	return block, object, found, err
}

// sending is a copy with an approved sender of anna, an index, and a log of 11 records with seals at 5, 8 and 11.
type sending struct {
	w     *world
	c     *copyOf
	is    domain.Sender
	d     *apitest.Sender
	run   string
	index *viaLedger
}

func newSending(t *testing.T) *sending {
	w := newWorld(t)
	c := w.copy()
	c.Alerts, c.MaxBatch = w.told, func() int64 { return mostBytes }
	s := &sending{w: w, c: c, index: &viaLedger{c: c}}
	c.Index = s.index
	s.is = w.enrol(c, anna, 1)
	_, err := c.Approve(t.Context(), ben, s.is.ID, "", "")
	require.NoError(t, err)
	s.d, s.run = s.log(t, "")
	return s
}

// log makes a log of the sender's device: a new run, or another history of the run that is named.
func (s *sending) log(t *testing.T, run string) (*apitest.Sender, string) {
	t.Helper()
	d := apitest.NewSender(t, s.is.DeviceID, 11)
	if run == "" {
		run = d.NewRun(t)
	} else {
		d.Run(t, run)
	}
	d.Add(t, run, 3)
	require.EqualValues(t, 5, d.Seal(t, run))
	d.Add(t, run, 2)
	require.EqualValues(t, 8, d.Seal(t, run))
	d.Add(t, run, 2)
	require.EqualValues(t, 11, d.Seal(t, run))
	return d, run
}

func batchOf(t *testing.T, d *apitest.Sender, run string, first, last int64) Batch {
	t.Helper()
	b, err := ReadBatch(d.Batch(t, run, first, last), mostBytes)
	require.NoError(t, err)
	return b
}

// entries gives the entries of a kind that name a stream.
func (s *sending) entries(t *testing.T, kind, stream string) (out []ledger.Entry) {
	t.Helper()
	top, _, _ := s.c.Registry.heads.newest()
	for n := int64(1); n <= top; n++ {
		b, err := s.c.Registry.heads.chain.Block(t.Context(), n)
		require.NoError(t, err)
		for _, e := range b.Entries {
			if name, _ := e.Value.Get("stream").Text(); e.Kind == kind && name == stream {
				out = append(out, e)
			}
		}
	}
	return out
}

// forkedEvents counts the events that say the sender forked.
func (s *sending) forkedEvents() (n int) {
	s.w.told.mu.Lock()
	defer s.w.told.mu.Unlock()
	for _, act := range s.w.told.order {
		if act == actForked {
			n++
		}
	}
	return n
}

func TestRepeats_TheSameRecordsAgain(t *testing.T) {
	s := newSending(t)
	ctx := t.Context()
	first, err := s.c.Take(ctx, anna, batchOf(t, s.d, s.run, 1, 5))
	require.NoError(t, err)
	require.Equal(t, 5, first.Accepted)

	// The same batch after a lost answer: nothing new is held, and the answer has the receipt of the block of the head.
	again, err := s.c.Take(ctx, anna, batchOf(t, s.d, s.run, 1, 5))
	require.NoError(t, err)
	require.Equal(t, Taken{Stream: s.run, Repeated: 5, Seq: 5, Hash: first.Hash, Block: first.Block, Receipt: first.Receipt}, again)
	require.Len(t, s.entries(t, ledger.KindSegment, s.run), 1)
	part, err := s.c.Take(ctx, anna, batchOf(t, s.d, s.run, 2, 4))
	require.NoError(t, err)
	require.Equal(t, 3, part.Repeated)
	require.Equal(t, first.Receipt, part.Receipt)

	// A batch that begins in what is held and goes on behind it: the first records count as repeated, the rest is taken.
	over, err := s.c.Take(ctx, anna, batchOf(t, s.d, s.run, 3, 8))
	require.NoError(t, err)
	require.Equal(t, [4]int{3, 3, 0, 8}, [4]int{over.Repeated, over.Accepted, over.Waiting, int(over.Seq)})
	segments := s.entries(t, ledger.KindSegment, s.run)
	require.Len(t, segments, 2)
	_, second := stretchOf(segments[1])
	require.Equal(t, [2]int64{6, 8}, [2]int64{second.first, second.last})
	whole, err := s.c.Take(ctx, anna, batchOf(t, s.d, s.run, 1, 8))
	require.NoError(t, err)
	require.Equal(t, 8, whole.Repeated)
	require.Equal(t, over.Receipt, whole.Receipt)
	require.Len(t, whole.Receipt.Entries, 1)
	require.Equal(t, string(segments[1].Line), whole.Receipt.Entries[0])

	// Records behind the seal of a batch that begins in what is held wait, as those of any batch.
	tail := batchOf(t, s.d, s.run, 7, 10)
	took, err := s.c.Take(ctx, anna, tail)
	require.NoError(t, err)
	require.Equal(t, [4]int{2, 0, 2, 8}, [4]int{took.Repeated, took.Accepted, took.Waiting, int(took.Seq)})
	require.Nil(t, took.Receipt)
}

// The index says what is held below the head. When it cannot, the answer is 503: a sender that comes back with another
// history is never told that its records are held.
func TestRepeats_WithoutTheIndexNothingIsRepeated(t *testing.T) {
	s := newSending(t)
	ctx := t.Context()
	for _, stretch := range [][2]int64{{1, 5}, {6, 8}} {
		_, err := s.c.Take(ctx, anna, batchOf(t, s.d, s.run, stretch[0], stretch[1]))
		require.NoError(t, err)
	}
	other, _ := s.log(t, s.run)
	unavailable := func(err error) {
		t.Helper()
		require.Equal(t, "store_unavailable", codeOf(err))
		require.Equal(t, "index", detailsOf(t, err)["store"])
	}
	for name, trouble := range map[string]func(){
		"it does not answer":          func() { s.index.away = true },
		"it has not the newest block": func() { s.index.behind = 1 },
		"it has not a record":         func() { s.index.lacks = map[int64]bool{1: true} },
		"there is none":               func() { s.c.Index = nil },
	} {
		t.Run(name, func(t *testing.T) {
			trouble()
			defer func() { *s.index, s.c.Index = viaLedger{c: s.c}, s.index }()
			for _, d := range []*apitest.Sender{s.d, other} {
				_, err := s.c.Take(ctx, anna, batchOf(t, d, s.run, 1, 5))
				unavailable(err)
			}
		})
	}
	require.Empty(t, s.entries(t, ledger.KindFork, s.run))
	require.Empty(t, s.w.store.names("fork/"))

	// A batch of the head alone names the record before it, which only the index can say.
	s.c.Index = nil
	_, err := s.c.Take(ctx, anna, batchOf(t, s.d, s.run, 8, 8))
	unavailable(err)
	s.c.Index = s.index

	// An index that says a held record is another one: the segment is read, and it is the same. Nothing is a fork.
	s.index.lies = map[int64][16]byte{2: {1}}
	_, err = s.c.Take(ctx, anna, batchOf(t, s.d, s.run, 1, 5))
	unavailable(err)
	require.Empty(t, s.entries(t, ledger.KindFork, s.run))
}

func TestRepeats_TwentyAtOnce(t *testing.T) {
	s := newSending(t)
	ctx := t.Context()
	var all sync.WaitGroup
	took := make([]Taken, 20)
	errs := make([]error, 20)
	for i := range took {
		all.Go(func() { took[i], errs[i] = s.c.Take(ctx, anna, batchOf(t, s.d, s.run, 1, 5)) })
	}
	all.Wait()
	accepted := 0
	for i, err := range errs {
		require.NoError(t, err, i)
		require.Equal(t, 5, took[i].Accepted+took[i].Repeated, i)
		require.NotNil(t, took[i].Receipt, i)
		require.EqualValues(t, 5, took[i].Seq)
		if took[i].Accepted > 0 {
			accepted++
		}
	}
	require.Equal(t, 1, accepted, "every record is held once")
	segments := s.entries(t, ledger.KindSegment, s.run)
	require.Len(t, segments, 1)
	object, _ := segments[0].Value.Get("object").Text()
	require.Contains(t, s.w.store.names("seg/"), object)
}

// A copy that stops between the segment and the block has entered nothing. The same batch again is new.
func TestRepeats_AfterAStopBetweenSegmentAndBlock(t *testing.T) {
	s := newSending(t)
	ctx := t.Context()
	type stopped struct{}
	s.c.Between = func(step string) {
		if step == "copied" {
			panic(stopped{})
		}
	}
	func() {
		defer func() { require.Equal(t, stopped{}, recover()) }()
		_, _ = s.c.Take(ctx, anna, batchOf(t, s.d, s.run, 1, 5))
	}()
	require.Len(t, s.w.store.names("seg/"), 1)
	require.Empty(t, s.entries(t, ledger.KindSegment, s.run))
	s.c.stop()

	next := s.w.copy()
	next.Alerts, next.MaxBatch, next.Index = s.w.told, func() int64 { return mostBytes }, &viaLedger{c: next}
	s.c = next
	took, err := next.Take(ctx, anna, batchOf(t, s.d, s.run, 1, 5))
	require.NoError(t, err)
	require.Equal(t, [2]int{5, 0}, [2]int{took.Accepted, took.Repeated})
	again, err := next.Take(ctx, anna, batchOf(t, s.d, s.run, 1, 5))
	require.NoError(t, err)
	require.Equal(t, [2]int{0, 5}, [2]int{again.Accepted, again.Repeated})
	// Every record is held once: one entry, and its object is there. The object of the copy that stopped stays, and no
	// entry names it.
	segments := s.entries(t, ledger.KindSegment, s.run)
	require.Len(t, segments, 1)
	object, _ := segments[0].Value.Get("object").Text()
	require.Contains(t, s.w.store.names("seg/"), object)
	require.Len(t, s.w.store.names("seg/"), 2)
}

func TestFork_AnotherHistoryUnderASeal(t *testing.T) {
	s := newSending(t)
	ctx := t.Context()
	for _, stretch := range [][2]int64{{1, 5}, {6, 8}} {
		_, err := s.c.Take(ctx, anna, batchOf(t, s.d, s.run, stretch[0], stretch[1]))
		require.NoError(t, err)
	}
	held, _ := s.d.Lines(t, s.run, 1, 8)
	other, _ := s.log(t, s.run)
	shown, seals := other.Lines(t, s.run, 1, 8)
	before := s.entries(t, ledger.KindSegment, s.run)

	// Without a seal that covers what differs, nothing proves that the sender itself says so: refused, and no fork.
	bare := batchOf(t, other, s.run, 1, 3)
	bare.Seals = nil
	_, err := s.c.Take(ctx, anna, bare)
	require.Equal(t, "batch_refused hash", reasonIn(err))
	require.EqualValues(t, 1, detailsOf(t, err)["seq"])
	bare = batchOf(t, other, s.run, 9, 10)
	bare.Seals = nil
	_, err = s.c.Take(ctx, anna, bare)
	require.Equal(t, "batch_refused link", reasonIn(err))
	require.EqualValues(t, 9, detailsOf(t, err)["seq"])
	require.Empty(t, s.entries(t, ledger.KindFork, s.run))
	require.NotContains(t, s.w.told.on, ForkedAlert)

	// The other history, whole and sealed, for records that are held: a fork at the first place that differs. Its first
	// record names record 5, which is held as another one.
	_, err = s.c.Take(ctx, anna, batchOf(t, other, s.run, 6, 8))
	require.Equal(t, "stream_fork", codeOf(err))
	want := map[string]any{"seq": int64(5), "held": record.HashOf(held[4]).String()}
	require.Equal(t, want, detailsOf(t, err))

	forks := s.entries(t, ledger.KindFork, s.run)
	require.Len(t, forks, 1)
	member := func(name string) string { text, _ := forks[0].Value.Get(name).Text(); return text }
	seq, _ := forks[0].Value.Get("seq").Whole()
	require.EqualValues(t, 5, seq)
	require.Equal(t, record.HashOf(held[4]).String(), member("held"))
	require.Equal(t, record.HashOf(shown[4]).String(), member("seen"))
	require.Equal(t, s.is.DeviceID, member("device_id"))
	// What the sender showed is kept, sealed: the records from the place up to the seal, and the seal.
	stream := segment.Stream{Owner: s.is.Owner, Device: s.is.DeviceID, ID: s.run}
	require.Equal(t, []string{member("object")}, s.w.store.names("fork/"))
	require.Equal(t, segment.ForkName(stream, 5, record.HashOf(shown[4])), member("object"))
	kept, err := s.c.Segments.(*segment.Store).ReadFork(ctx, stream, member("object"))
	require.NoError(t, err)
	require.Equal(t, shown[5:8], kept.Records)
	require.Equal(t, [][]byte{seals[len(seals)-1]}, kept.Seals)
	require.Equal(t, record.HashOf(shown[4]), kept.Prev)
	for _, line := range shown {
		require.NotContains(t, string(s.w.store.objects[member("object")]), string(line))
	}
	// The held history is what it was.
	require.Equal(t, before, s.entries(t, ledger.KindSegment, s.run))
	require.Contains(t, s.w.told.on, ForkedAlert)
	require.Equal(t, s.is.ID, s.w.told.on[ForkedAlert]["sender_id"])

	// The sender is forked, and the ledger and the event say so, once.
	now, err := s.c.current(ctx)
	require.NoError(t, err)
	is, _ := now.device(s.is.DeviceID)
	require.Equal(t, domain.SenderForked, is.State)
	require.NoError(t, s.c.Registry.Keep(ctx))
	require.Equal(t, 1, s.forkedEvents())

	// The stream takes nothing more, from either history, and says why each time. One entry stays one.
	for _, d := range []*apitest.Sender{s.d, other} {
		for _, stretch := range [][2]int64{{9, 11}, {1, 5}, {6, 8}} {
			_, err = s.c.Take(ctx, anna, batchOf(t, d, s.run, stretch[0], stretch[1]))
			require.Equal(t, "stream_fork", codeOf(err))
			require.Equal(t, want, detailsOf(t, err))
		}
	}
	require.Len(t, s.entries(t, ledger.KindFork, s.run), 1)
	heads, _, _, err := s.c.Heads(ctx, anna, s.is.DeviceID, []string{s.run})
	require.NoError(t, err)
	require.Equal(t, []Head{{Stream: s.run, Forked: true}}, heads)

	// The other streams of the sender go on, and a second one of them can fork too: the sender is forked already.
	next, run := s.log(t, "")
	took, err := s.c.Take(ctx, anna, batchOf(t, next, run, 1, 5))
	require.NoError(t, err)
	require.Equal(t, 5, took.Accepted)
	heads, _, _, err = s.c.Heads(ctx, anna, s.is.DeviceID, []string{s.run, run})
	require.NoError(t, err)
	require.Equal(t, []Head{{Stream: s.run, Forked: true}, {Stream: run, Seq: 5, Hash: took.Hash, Block: took.Block}}, heads)
	second, _ := s.log(t, run)
	theirs, _ := second.Lines(t, run, 1, 1)
	mine, _ := next.Lines(t, run, 1, 1)
	_, err = s.c.Take(ctx, anna, batchOf(t, second, run, 1, 5))
	require.Equal(t, "stream_fork", codeOf(err))
	// The place is below the head here, so its held hash was read from its segment.
	require.Equal(t, map[string]any{"seq": int64(1), "held": record.HashOf(mine[0]).String()}, detailsOf(t, err))
	fork := s.entries(t, ledger.KindFork, run)
	require.Len(t, fork, 1)
	seen, _ := fork[0].Value.Get("seen").Text()
	require.Equal(t, record.HashOf(theirs[0]).String(), seen)
	require.NoError(t, s.c.Registry.Keep(ctx))
	require.Equal(t, 1, s.forkedEvents())

	// A copy that starts now knows all of it from the ledger.
	s.c.stop()
	late := s.w.copy()
	late.Index = &viaLedger{c: late}
	_, err = late.Take(ctx, anna, batchOf(t, s.d, s.run, 9, 11))
	require.Equal(t, "stream_fork", codeOf(err))
	require.Equal(t, want, detailsOf(t, err))
}

// A batch that follows the held head and names another record there.
func TestFork_TheNextBatchNamesAnotherHead(t *testing.T) {
	s := newSending(t)
	ctx := t.Context()
	_, err := s.c.Take(ctx, anna, batchOf(t, s.d, s.run, 1, 5))
	require.NoError(t, err)
	other, _ := s.log(t, s.run)
	// No index is needed: the head is in the ledger.
	s.c.Index = nil
	bare := batchOf(t, other, s.run, 6, 8)
	bare.Seals = nil
	_, err = s.c.Take(ctx, anna, bare)
	require.Equal(t, "batch_refused link", reasonIn(err))
	_, err = s.c.Take(ctx, anna, batchOf(t, other, s.run, 6, 8))
	require.Equal(t, "stream_fork", codeOf(err))
	held, _ := s.d.Lines(t, s.run, 5, 5)
	require.Equal(t, map[string]any{"seq": int64(5), "held": record.HashOf(held[0]).String()}, detailsOf(t, err))
	require.Len(t, s.entries(t, ledger.KindFork, s.run), 1)
}

func TestRefused_ThreeInADay(t *testing.T) {
	s := newSending(t)
	ctx := t.Context()
	_, err := s.c.Take(ctx, anna, batchOf(t, s.d, s.run, 1, 5))
	require.NoError(t, err)
	other, _ := s.log(t, s.run)
	refuse := func() {
		t.Helper()
		bare := batchOf(t, other, s.run, 6, 8)
		bare.Seals = nil
		_, err := s.c.Take(ctx, anna, bare)
		require.Equal(t, "batch_refused link", reasonIn(err))
	}
	refuse()
	refuse()
	require.NotContains(t, s.w.told.on, RefusedAlert)
	// A day later the two no longer count.
	s.w.clock.Add(24*time.Hour + time.Second)
	refuse()
	refuse()
	require.NotContains(t, s.w.told.on, RefusedAlert)
	// Somebody else's batch for the sender counts nothing: it is not refused, it is not found.
	_, err = s.c.Take(ctx, ben, batchOf(t, other, s.run, 6, 8))
	require.Equal(t, "sender_not_found", codeOf(err))
	require.NotContains(t, s.w.told.on, RefusedAlert)
	// An answer that is no refusal counts nothing either.
	_, err = s.c.Take(ctx, anna, batchOf(t, s.d, s.run, 9, 11))
	require.Equal(t, "stream_gap", codeOf(err))
	require.NotContains(t, s.w.told.on, RefusedAlert)
	refuse()
	require.Equal(t, map[string]any{"device_id": s.is.DeviceID, "stream": s.run}, s.w.told.on[RefusedAlert])
}
