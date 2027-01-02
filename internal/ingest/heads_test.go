package ingest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

const (
	runA = "run_01KDHS8C4E2V7M9QXW3TZR5B6A"
	runB = "run_01KDHS8C4E2V7M9QXW3TZR5B6B"
)

// headAt is the hash that the tests give the record of that number.
func headAt(stream string, seq int64) record.Hash {
	return record.HashOf(fmt.Appendf(nil, "%s %d", stream, seq))
}

func segmentOf(dev, stream string, first, last int64, more ...record.Member) record.Value {
	place, other := dev+"/"+stream+"/", record.HashOf([]byte("other")).String()
	return record.ObjectValue(append([]record.Member{text("kind", ledger.KindSegment), text("device_id", dev), text("stream", stream),
		record.Field("first", record.WholeValue(first)), record.Field("last", record.WholeValue(last)), text("head", headAt(stream, last).String()),
		text("object", fmt.Sprintf("seg/%s%012d-%012d-0123456789abcdef.seg", place, first, last)), text("object_hash", other), text("plain_hash", other),
		text("key", "key/"+place+"202612.key"), record.Field("seal_seq", record.WholeValue(last)), record.Field("seal_ts", record.WholeValue(1))}, more...)...)
}

func (c *copyOf) segment(t *testing.T, stream string, first, last int64) error {
	t.Helper()
	_, err := c.people.l.Append(t.Context(), segmentOf(device(1), stream, first, last))
	return err
}

func (c *copyOf) stands(t *testing.T, by caller, stream string, seq int64) {
	t.Helper()
	found, _, _, err := c.Heads(t.Context(), by, device(1), []string{stream}, nil)
	require.NoError(t, err)
	require.Equal(t, seq, found[0].Seq)
	if seq > 0 {
		require.Equal(t, headAt(stream, seq), found[0].Hash)
	}
}

func (c *copyOf) low() int64 {
	h := c.Registry.heads
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.low
}

func entryOf(t testing.TB, v record.Value) ledger.Entry {
	t.Helper()
	e, err := ledger.NewEntry(v)
	require.NoError(t, err)
	return e
}

func TestHeads_EachStretchOnce(t *testing.T) {
	w := newWorld(t)
	w.auto = true
	one, two := w.copy(), w.copy()
	w.enrol(one, anna, 1)
	one.stands(t, anna, runA, 0)
	require.NoError(t, one.segment(t, runA, 1, 5))
	require.ErrorIs(t, two.segment(t, runA, 1, 5), ledger.ErrDropped, "another copy, which had not read the block")
	require.ErrorIs(t, two.segment(t, runA, 7, 9), ledger.ErrDropped)
	require.NoError(t, two.segment(t, runA, 6, 9))
	require.NoError(t, two.segment(t, runB, 1, 1))
	for _, c := range []*copyOf{one, two} {
		c.stands(t, anna, runA, 9)
		c.stands(t, anna, runB, 1)
	}
	_, _, _, err := one.Heads(t.Context(), ben, device(1), []string{runA}, nil)
	refused(t, err, "sender_not_found")
}

// The mark is written at most once a minute, and the tables of the senders may be further by then.
func TestHeads_TheTablesAreAheadOfTheMark(t *testing.T) {
	w := newWorld(t)
	w.auto = true
	c := w.copy()
	w.enrol(c, anna, 1)
	require.NoError(t, c.segment(t, runA, 1, 4))
	require.NoError(t, c.Registry.Keep(t.Context()))
	mark := w.db.copy().mark
	require.NoError(t, c.segment(t, runA, 5, 9))
	w.enrol(c, anna, 2)
	require.NoError(t, c.Registry.Keep(t.Context()))
	n, _, _ := c.Registry.heads.newest()
	require.Equal(t, n, w.db.copy().applied)
	require.Less(t, mark.N, n)
	c.stop()

	w.db.putBack(moment{mark: mark, applied: w.db.copy().applied, rows: w.db.copy().rows})
	c = w.copy()
	require.ErrorIs(t, c.segment(t, runA, 5, 9), ledger.ErrDropped)
	c.stands(t, anna, runA, 9)

	// The whole ledger is read again, past the block that the ledger of this copy stands at.
	other := w.copy()
	other.stands(t, anna, runA, 9)
	require.NoError(t, other.segment(t, runA, 10, 12))
	c.Registry.keeping.Lock()
	err := c.Registry.again(t.Context())
	c.Registry.keeping.Unlock()
	require.NoError(t, err)
	require.ErrorIs(t, c.segment(t, runA, 10, 12), ledger.ErrDropped)
	c.stands(t, anna, runA, 12)
}

// started is a ledger with a stream far below the mark, and a new copy that began at the mark.
func started(t *testing.T) (*world, *copyOf) {
	w := newWorld(t)
	w.auto = true
	c := w.copy()
	w.enrol(c, anna, 1)
	require.NoError(t, c.segment(t, runA, 1, 4))
	c.stands(t, anna, runA, 4) // the cache has it
	require.NoError(t, c.segment(t, runA, 5, 9))
	for i := range int64(4) {
		require.NoError(t, c.segment(t, runB, i+1, i+1))
	}
	c.stop()
	n, hash, _ := c.Registry.heads.newest()
	w.db.putBack(moment{mark: &domain.Mark{Epoch: 1, N: n, Hash: hash.String()}, applied: w.db.copy().applied, rows: w.db.copy().rows})
	return w, w.copy()
}

func TestHeads_ACacheThatLostItsLastWrite(t *testing.T) {
	_, c := started(t)
	require.ErrorIs(t, c.segment(t, runA, 5, 9), ledger.ErrDropped, "nobody read down to the stream yet")
	c.stands(t, anna, runA, 9)
	require.ErrorIs(t, c.segment(t, runA, 5, 9), ledger.ErrDropped)
	require.NoError(t, c.segment(t, runA, 10, 10))
}

func TestHeads_TheCacheSparesTheReading(t *testing.T) {
	w, c := started(t)
	c.stands(t, anna, runA, 9)
	c.stop()
	c = w.copy()
	c.stands(t, anna, runA, 9)
	n, _, _ := c.Registry.heads.newest()
	require.Equal(t, n-1, c.low(), "no block was read back")
	require.NoError(t, c.segment(t, runA, 10, 10), "what the cache pointed to is there for the ledger too")
	c.stop()

	require.NoError(t, w.cache.Del(t.Context(), hintKey(1, streamID{device(1), runA})))
	c = w.copy()
	c.stands(t, anna, runA, 10)
	c.stands(t, anna, "install", 0)
}

// A cache of another ledger, or of one that was written over, names a block with another hash.
func TestHeads_ACacheOfAnotherLedger(t *testing.T) {
	w, c := started(t)
	n, hash, _ := c.Registry.heads.newest()
	for n == 0 {
		require.NoError(t, c.Ledger.Follow(t.Context()))
		n, hash, _ = c.Registry.heads.newest()
	}
	key := hintKey(1, streamID{device(1), runA})
	id := streamID{device(1), runA}
	put := func(block, upto int64, hash record.Hash) { // with a good tag
		require.NoError(t, c.Hints.write(t.Context(), 1, id, hint{Block: block, Upto: upto, Hash: hash.String()}))
	}
	old := int64(3) // the entry of 1 to 4
	is, ok := c.confirm(t.Context(), id, hint{Block: old, Upto: n, Hash: hash.String()})
	require.True(t, ok)
	require.EqualValues(t, 4, is.seq, "with the right hash it would count")
	for _, set := range []func(){
		func() { put(old, n, record.HashOf([]byte("another"))) },
		func() { put(old, n+5, hash) },
		func() { put(old-1, n, hash) },
		func() { put(n, old, hash) },
		func() { require.NoError(t, w.cache.Set(t.Context(), key, "{", time.Hour)) },
		// All of it is true but the claim that nothing came in between, and whoever wrote it has no key.
		func() {
			require.NoError(t, w.cache.Set(t.Context(), key, fmt.Sprintf(`{"block":%d,"upto":%d,"upto_hash":%q}`, old, n, hash), time.Hour))
		},
		// The hint of another stream, which was made by a copy.
		func() {
			c.stands(t, anna, runB, 4)
			other, _, err := w.cache.Get(t.Context(), hintKey(1, streamID{device(1), runB}))
			require.NoError(t, err)
			require.NotEmpty(t, other)
			require.NoError(t, w.cache.Set(t.Context(), key, other, time.Hour))
		},
	} {
		set()
		c = w.copy()
		c.stands(t, anna, runA, 9)
		require.ErrorIs(t, c.segment(t, runA, 5, 9), ledger.ErrDropped)
	}
}

func TestHints_OneKeyForAllCopies(t *testing.T) {
	w := newWorld(t)
	one, two := w.copy().Hints, w.copy().Hints
	id, is := streamID{device(1), runA}, domain.Sender{Block: 2}
	at := hint{Block: 3, Upto: 4, Hash: "h"}
	require.NoError(t, one.write(t.Context(), 1, id, at))
	got, ok := two.read(t.Context(), 1, id, is)
	require.True(t, ok)
	require.Equal(t, at.Upto, got.Upto)
	raw, _, err := w.cache.Get(t.Context(), hintKey(1, id))
	require.NoError(t, err)
	require.NoError(t, w.cache.Set(t.Context(), hintKey(2, id), raw, time.Hour))
	_, ok = two.read(t.Context(), 2, id, is)
	require.False(t, ok, "another epoch")

	// A key that does not open is replaced, here because it is that of another ledger.
	foreign := &Hints{Cache: w.cache, Sealer: noSeal{}, Clock: w.clock, Tenant: "tnt_two"}
	_, ok = foreign.read(t.Context(), 1, id, is)
	require.False(t, ok)
	require.NoError(t, foreign.write(t.Context(), 1, id, at))
	_, ok = foreign.read(t.Context(), 1, id, is)
	require.True(t, ok)
}

// away is a key service that does not answer, and counts how often it was asked.
type away struct {
	noSeal
	asked int
}

func (a *away) Seal(context.Context, string, []byte, string) (string, error) {
	a.asked++
	return "", errDown
}

func TestHints_TheKeyServiceIsAway(t *testing.T) {
	w := newWorld(t)
	service := &away{}
	h := &Hints{Cache: w.cache, Sealer: service, Clock: w.clock, Tenant: "tnt_one"}
	for range 100 {
		require.Error(t, h.write(t.Context(), 1, streamID{device(1), runA}, hint{Block: 3, Upto: 4}))
	}
	require.Equal(t, 1, service.asked)
	w.clock.Add(hintsAfter)
	require.Error(t, h.write(t.Context(), 1, streamID{device(1), runA}, hint{Block: 3, Upto: 4}))
	require.Equal(t, 2, service.asked)
}

// One block names both streams, so only the tag tells whose hint it is.
func TestHeads_TheHintOfAnotherStream(t *testing.T) {
	w := newWorld(t)
	w.auto = true
	c := w.copy()
	w.enrol(c, anna, 1)
	_, err := c.people.l.Append(t.Context(), segmentOf(device(1), runA, 1, 4), segmentOf(device(1), runB, 1, 4))
	require.NoError(t, err)
	require.NoError(t, c.segment(t, runA, 5, 9))
	c.stands(t, anna, runB, 4)
	raw, there, err := w.cache.Get(t.Context(), hintKey(1, streamID{device(1), runB}))
	require.NoError(t, err)
	require.True(t, there)
	require.NoError(t, w.cache.Set(t.Context(), hintKey(1, streamID{device(1), runA}), raw, time.Hour))
	_, err = c.people.l.Append(t.Context(), segmentOf(device(1), "install", 1, 1))
	require.NoError(t, err)
	c.stop()
	n, hash, _ := c.Registry.heads.newest()
	w.db.putBack(moment{mark: &domain.Mark{Epoch: 1, N: n, Hash: hash.String()}})
	w.db.rows = map[string]domain.Sender{}
	c = w.copy()
	c.stands(t, anna, runA, 9)
}

// The number that is told is that of a block which every head has seen.
func TestHeads_ABlockWhileTheyAreRead(t *testing.T) {
	w := newWorld(t)
	w.auto = true
	c := w.copy()
	w.enrol(c, anna, 1)
	require.NoError(t, c.segment(t, runA, 1, 3))
	n, _, _ := c.Registry.heads.newest()
	c.Hints.Cache = &during{Client: c.Hints.Cache, do: func() { require.NoError(t, c.segment(t, runA, 4, 6)) }}
	found, told, _, err := c.Heads(t.Context(), anna, device(1), []string{runA, runB}, nil)
	require.NoError(t, err)
	require.EqualValues(t, 3, found[0].Seq)
	require.Equal(t, n, told)
}

// during does something at the first write of a value.
type during struct {
	cache.Client
	do func()
}

func (d *during) Set(ctx context.Context, key, value string, life time.Duration) error {
	if d.do != nil {
		d.do()
		d.do = nil
	}
	return d.Client.Set(ctx, key, value, life)
}

// The hint points to a block that cannot be read. The request must not end before somebody is told.
func TestHeads_TheHintPointsToADamagedBlock(t *testing.T) {
	w, c := started(t)
	c.stands(t, anna, runA, 9)
	require.NoError(t, c.Registry.Keep(t.Context())) // so that the next start does not read the whole ledger for the senders
	c.stop()
	at, ok := c.Hints.read(t.Context(), 1, streamID{device(1), runA}, domain.Sender{Block: 1})
	require.True(t, ok)
	w.store.mu.Lock()
	w.store.objects[ledger.Key(at.Block)] = []byte("damaged")
	w.store.mu.Unlock()
	c = w.copy()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error)
	go func() {
		_, _, _, err := c.Heads(ctx, anna, device(1), []string{runA}, nil)
		done <- err
	}()
	require.Eventually(t, func() bool { return w.told.isOn(UnreadableAlert) }, headFor, time.Millisecond)
	cancel()
	require.Error(t, <-done)
}

func TestJudge_SegmentsOfOneBlock(t *testing.T) {
	w := newWorld(t)
	w.auto = true
	c := w.copy()
	is := w.enrol(c, anna, 1)
	one := func(v ...record.Value) (out []ledger.Entry) {
		for _, v := range v {
			out = append(out, entryOf(t, v))
		}
		return out
	}
	system := record.ObjectValue(text("kind", "system"))
	retired := entry(actRetired, is.ID, device(1), system, text("said", headAt("a", 1).String()))
	classed := entry(actClassed, is.ID, device(1), system, text("class", "long"), record.Field("from", record.WholeValue(1)))
	seg := func(first, last int64, more ...record.Member) []ledger.Entry {
		return one(segmentOf(device(1), runA, first, last, more...))
	}
	for name, cs := range map[string]struct {
		calls [][]ledger.Entry
		good  []bool
	}{
		"the same stretch twice":    {[][]ledger.Entry{seg(1, 3), seg(1, 3)}, []bool{true, false}},
		"one after the other":       {[][]ledger.Entry{seg(1, 3), seg(4, 5)}, []bool{true, true}},
		"a call that falls":         {[][]ledger.Entry{one(segmentOf(device(1), runA, 1, 3), segmentOf(device(1), runA, 5, 6)), seg(1, 2)}, []bool{false, true}},
		"a gap":                     {[][]ledger.Entry{seg(2, 3)}, []bool{false}},
		"after the retirement":      {[][]ledger.Entry{one(retired), seg(1, 3)}, []bool{true, false}},
		"before the retirement":     {[][]ledger.Entry{seg(1, 3), one(retired)}, []bool{true, true}},
		"no such sender":            {[][]ledger.Entry{one(segmentOf(device(9), runA, 1, 3))}, []bool{false}},
		"another class":             {[][]ledger.Entry{seg(1, 3, text("class", "long"))}, []bool{false}},
		"the class before a change": {[][]ledger.Entry{one(classed), seg(1, 3)}, []bool{true, false}},
		"the class after a change":  {[][]ledger.Entry{one(classed), seg(1, 3, text("class", "long"))}, []bool{true, true}},
		"numbers the wrong way":     {[][]ledger.Entry{seg(1, 0)}, []bool{false}},
		"the object of another run": {[][]ledger.Entry{one(renamed(segmentOf(device(1), runA, 1, 3), "object", runB))}, []bool{false}},
		"the key of another run":    {[][]ledger.Entry{one(renamed(segmentOf(device(1), runA, 1, 3), "key", runB))}, []bool{false}},
	} {
		var good []bool
		for _, err := range c.Registry.Judge(cs.calls) {
			good = append(good, err == nil)
		}
		require.Equal(t, cs.good, good, name)
	}
}

// renamed puts another run into the member of an entry.
func renamed(v record.Value, member, run string) record.Value {
	var out []record.Member
	for _, m := range v.Members() {
		if m.Name == member {
			name, _ := m.Value.Text()
			m = text(member, strings.Replace(name, runA, run, 1))
		}
		out = append(out, m)
	}
	return record.ObjectValue(out...)
}

func blockOf(t testing.TB, n int64, v ...record.Value) *ledger.Block {
	b := &ledger.Block{Header: ledger.Header{N: n, Epoch: 1}}
	for _, v := range v {
		b.Entries = append(b.Entries, entryOf(t, v))
	}
	return b
}

func TestHeads_WhatANewerVersionWrote(t *testing.T) {
	id := streamID{device(1), runA}
	stone := record.ObjectValue(text("kind", ledger.KindTombstone), text("device_id", device(1)), text("stream", runA))
	for name, c := range map[string]struct {
		blocks []record.Value
		seq    int64
		fine   bool
	}{
		"a member that is not known":   {[]record.Value{segmentOf(device(1), runA, 1, 3, text("colour", "blue"))}, 3, true},
		"no head":                      {[]record.Value{segmentOf(device(1), runA, 1, 3), record.ObjectValue(text("kind", "segment"), text("device_id", device(1)), text("stream", runA))}, 0, false},
		"a stretch that does not join": {[]record.Value{segmentOf(device(1), runA, 1, 3), segmentOf(device(1), runA, 5, 6)}, 0, false},
		"a good one after it":          {[]record.Value{segmentOf(device(1), runA, 1, 3), segmentOf(device(1), runA, 5, 6), segmentOf(device(1), runA, 7, 8)}, 0, false},
		"a tombstone":                  {[]record.Value{segmentOf(device(1), runA, 1, 3), stone}, 3, false},
		"a segment after a tombstone":  {[]record.Value{segmentOf(device(1), runA, 1, 3), stone, segmentOf(device(1), runA, 4, 6)}, 6, true},
		"a tombstone of another":       {[]record.Value{segmentOf(device(1), runA, 1, 3), renamed(stone, "stream", runB)}, 3, true},
	} {
		h := newHeads(nil)
		for i, v := range c.blocks {
			require.NoError(t, h.see(t.Context(), blockOf(t, int64(i+1), v)))
		}
		is := h.streams[id]
		require.Equal(t, c.seq, is.seq, name)
		require.Equal(t, c.fine, is.usable() == nil, name)
	}
	h := newHeads(nil)
	require.NoError(t, h.see(t.Context(), blockOf(t, 8, stone)))
	require.Error(t, h.streams[id].usable())
	require.NoError(t, h.see(t.Context(), blockOf(t, 9, segmentOf(device(1), runA, 4, 6))), "a window that begins at the tombstone")
	require.NoError(t, h.streams[id].usable())
	require.EqualValues(t, 6, h.streams[id].seq)
	h = newHeads(nil)
	require.NoError(t, h.see(t.Context(), blockOf(t, 5)))
	require.NoError(t, h.see(t.Context(), blockOf(t, 5, segmentOf(device(1), runA, 1, 3))), "a block that is there")
	require.Empty(t, h.streams)
	require.Error(t, h.see(t.Context(), blockOf(t, 7)))
}

// chainOf gives blocks by number, and an error for the one that is bad.
type chainOf struct {
	Chain
	blocks map[int64]*ledger.Block
	bad    map[int64]error
}

func (c *chainOf) Block(_ context.Context, n int64) (*ledger.Block, error) {
	if err := c.bad[n]; err != nil {
		return nil, err
	}
	return c.blocks[n], nil
}

func TestReadBack_ABlockThatCannotBeRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t)
		chain := &chainOf{blocks: map[int64]*ledger.Block{}, bad: map[int64]error{2: ledger.ErrBehind}}
		var before record.Hash
		for n := int64(1); n <= 4; n++ {
			b := blockOf(t, n)
			if n == 1 {
				b = blockOf(t, n, segmentOf(device(1), runA, 1, 3))
			}
			b.Prev, b.Hash = before, record.HashOf([]byte{byte(n)})
			before, chain.blocks[n] = b.Hash, b
		}
		r := NewRegistry(RegistryOptions{Chain: chain, Alerts: w.told, Clock: w.clock})
		require.NoError(t, r.heads.see(t.Context(), chain.blocks[4]))
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		go r.ReadBack(ctx)
		id := streamID{device(1), runA}
		ask := func() (head, bool, error) {
			short, cancel := context.WithTimeout(ctx, 3*readAgain)
			defer cancel()
			return r.heads.wait(short, id, 1)
		}
		_, _, err := ask()
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.True(t, w.told.isOn(UnreadableAlert))
		_, found, err := r.heads.wait(ctx, id, 3)
		require.NoError(t, err)
		require.False(t, found, "what is above the bad block still answers")

		chain.bad[2] = errDown
		_, _, err = ask()
		require.ErrorIs(t, err, context.DeadlineExceeded)
		delete(chain.bad, 2)
		w.told.mu.Lock()
		w.told.stuck = 3
		w.told.mu.Unlock()
		is, found, err := ask()
		require.NoError(t, err)
		time.Sleep(4 * readAgain)
		synctest.Wait()
		require.True(t, found)
		require.EqualValues(t, 3, is.seq)
		require.False(t, w.told.isOn(UnreadableAlert))
	})
}

func TestReadBack_ABlockThatIsNotTheOneNamed(t *testing.T) {
	below := blockOf(t, 1)
	h := newHeads(&chainOf{blocks: map[int64]*ledger.Block{1: below}})
	top := blockOf(t, 2)
	top.Prev = record.HashOf([]byte("another"))
	require.NoError(t, h.see(t.Context(), top))
	require.True(t, errors.Is(h.below(t.Context()), ledger.ErrBehind))
	require.EqualValues(t, 1, h.low)
}

// pointer is an index that says where the newest segment of a stream is.
type pointer struct {
	block, reached int64
	none           bool
	err            error
	asked          int
}

func (p *pointer) Newest(context.Context, string, string) (block, reached int64, found bool, err error) {
	p.asked++
	return p.block, p.reached, !p.none, p.err
}

// following is started, with a copy that has looked at the ledger: it knows the newest block.
func following(t *testing.T) (*world, *copyOf) {
	t.Helper()
	w, c := started(t)
	require.NoError(t, c.Ledger.Follow(t.Context()))
	return w, c
}

func (p *pointer) Held(context.Context, string, string, int64, int64) (map[int64][16]byte, int64, error) {
	return nil, 0, errors.New("not asked in these tests")
}

func (p *pointer) Covering(context.Context, string, string, int64) (int64, string, bool, error) {
	return 0, "", false, errors.New("not asked in these tests")
}

// blockWith gives the number of the block that holds the segment of a stream which begins at first.
func blockWith(t *testing.T, c *copyOf, stream string, first int64) int64 {
	t.Helper()
	top, _, _ := c.Registry.heads.newest()
	for n := int64(1); n <= top; n++ {
		b, err := c.Registry.heads.chain.Block(t.Context(), n)
		require.NoError(t, err)
		for _, e := range b.Entries {
			at, _ := e.Value.Get("first").Whole()
			if name, _ := e.Value.Get("stream").Text(); e.Kind == ledger.KindSegment && name == stream && at == first {
				return n
			}
		}
	}
	t.Fatalf("no block holds the segment %s from %d", stream, first)
	return 0
}

// The index only points: the head is read from the block that it names, and counts when the store holds nothing newer.
func TestHeads_TheIndexPointsToTheBlock(t *testing.T) {
	forgets := func(t *testing.T, w *world) {
		require.NoError(t, w.cache.Del(t.Context(), hintKey(1, streamID{device(1), runA})))
	}

	t.Run("the index has reached the head", func(t *testing.T) {
		w, c := following(t)
		forgets(t, w)
		n, _, _ := c.Registry.heads.newest()
		index := &pointer{block: blockWith(t, c, runA, 5), reached: n}
		c.Index = index
		c.stands(t, anna, runA, 9)
		require.Equal(t, 1, index.asked)
		require.Equal(t, n-1, c.low(), "no block was read back")
		require.NoError(t, c.segment(t, runA, 10, 10))
		// What the window has is not asked for again.
		c.stands(t, anna, runA, 10)
		require.Equal(t, 1, index.asked)
	})

	t.Run("the index is behind", func(t *testing.T) {
		w, c := following(t)
		forgets(t, w)
		at := blockWith(t, c, runA, 1)
		c.Index = &pointer{block: at, reached: at}
		c.stands(t, anna, runA, 9)
		require.Equal(t, at, c.low(), "the blocks that the index has not reached were read, and no other")
	})

	t.Run("the index is old and says that it is not", func(t *testing.T) {
		w, c := following(t)
		forgets(t, w)
		n, _, _ := c.Registry.heads.newest()
		c.Index = &pointer{block: blockWith(t, c, runA, 1), reached: n}
		// The store has the segment that came after the one the index points to.
		newer := fmt.Sprintf("seg/%s/%s/%012d-%012d-0123456789abcdef.seg", device(1), runA, 5, 9)
		_, err := w.store.PutIfAbsent(t.Context(), newer, strings.NewReader("x"), 1)
		require.NoError(t, err)
		c.stands(t, anna, runA, 9)
		require.ErrorIs(t, c.segment(t, runA, 5, 9), ledger.ErrDropped)
		require.NoError(t, c.segment(t, runA, 10, 10))
	})

	t.Run("an index that cannot be used", func(t *testing.T) {
		for name, index := range map[string]func(at, n int64) *pointer{
			"it does not answer":          func(at, n int64) *pointer { return &pointer{block: at, reached: n, err: errors.New("stopped")} },
			"it knows nothing":            func(_, n int64) *pointer { return &pointer{reached: n, none: true} },
			"it is ahead of this copy":    func(at, n int64) *pointer { return &pointer{block: at, reached: n + 1} },
			"a block above what it has":   func(at, _ int64) *pointer { return &pointer{block: at, reached: at - 1} },
			"a block that is none":        func(_, n int64) *pointer { return &pointer{reached: n} },
			"a block of another stream":   func(at, n int64) *pointer { return &pointer{block: at + 1, reached: n} },
			"a block without any segment": func(_, n int64) *pointer { return &pointer{block: 1, reached: n} },
		} {
			t.Run(name, func(t *testing.T) {
				w, c := following(t)
				forgets(t, w)
				n, _, _ := c.Registry.heads.newest()
				c.Index = index(blockWith(t, c, runA, 5), n)
				c.stands(t, anna, runA, 9)
				require.NoError(t, c.segment(t, runA, 10, 10))
			})
		}
	})

	t.Run("the cache goes first", func(t *testing.T) {
		_, c := following(t)
		index := &pointer{none: true}
		c.Index = index
		c.stands(t, anna, runA, 9)
		require.Zero(t, index.asked)
	})
}
