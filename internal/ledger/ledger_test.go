package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/domain"
)

func entriesOf(t *testing.T, id string) []Entry {
	t.Helper()
	e, err := NewEntry(note(id))
	require.NoError(t, err)
	return []Entry{e}
}

// twoWriters appends many entries through two copies at once and checks that one chain holds each of them once.
func twoWriters(t *testing.T, first, second *Ledger, r Reader, total int) {
	t.Helper()
	receipts := make([]*Receipt, total)
	faults := make([]error, total)
	var all sync.WaitGroup
	for i := range total {
		l := first
		if i%2 == 1 {
			l = second
		}
		all.Go(func() { receipts[i], faults[i] = l.Append(context.Background(), note(fmt.Sprint(i))) })
	}
	all.Wait()

	blocks := chain(t, r)
	seen := map[string]int64{}
	hashes := make([][]string, len(blocks))
	for i, b := range blocks {
		require.EqualValues(t, i+1, b.N)
		hashes[i] = b.hashes()
		for _, e := range b.Entries {
			if e.Kind == "note" {
				_, twice := seen[string(e.Line)]
				require.False(t, twice, "%s is there twice", e.Line)
				seen[string(e.Line)] = b.N
			}
		}
	}
	require.Len(t, seen, total)
	for i, got := range receipts {
		require.NoError(t, faults[i])
		require.Len(t, got.Entries, 1)
		require.Equal(t, got.Block, seen[got.Entries[0]])
		b := blocks[got.Block-1]
		require.Equal(t, b.Signed, got.Header)
		require.True(t, slices.Equal(hashes[got.Block-1], got.EntryHashes))
	}
}

func TestAppend_TwoCopiesWriteOneChain(t *testing.T) {
	w := newWorld(t)
	o := w.options()
	o.Gather = func() time.Duration { return 5 * time.Millisecond } // for fewer blocks; the result does not hang on it
	first, second := run(t, New(o)), run(t, New(o))
	twoWriters(t, first, second, w.options().Reader, 10_000)
}

func TestAppend_ReceiptIsWhatTheIssueSays(t *testing.T) {
	w := newWorld(t)
	l := run(t, New(w.options()))
	got, err := l.Append(t.Context(), note("a"), note("b"))
	require.NoError(t, err)
	require.EqualValues(t, 2, got.Block)
	require.Equal(t, []string{`{"id":"not_0000000000000000000000000a","kind":"note"}`,
		`{"id":"not_0000000000000000000000000b","kind":"note"}`}, got.Entries)
	body, err := record.Open(record.PrefixReceipt, got.Header, record.PolicyHybrid, w.keys)
	require.NoError(t, err)
	h, err := readHeader(body)
	require.NoError(t, err)
	require.Equal(t, record.HashOf([]byte("[]")), h.Senders)
	require.Equal(t, "https://odin.test", h.Origin)
	require.Equal(t, "tnt_one", h.Tenant)
	b, err := json.Marshal(got)
	require.NoError(t, err)
	var form map[string]any
	require.NoError(t, json.Unmarshal(b, &form))
	require.Len(t, form, 3)
	require.Contains(t, form, "header")
	require.Contains(t, form, "entry_hashes")
	require.Contains(t, form, "entries")
}

func TestAppend_NoAnswerBeforeTheBlockWasReadBack(t *testing.T) {
	w := newWorld(t)
	l := run(t, New(w.options()))
	_, err := l.Append(t.Context(), note("a"))
	require.NoError(t, err)
	w.store.mu.Lock()
	w.store.failGet = func(key string) error {
		if key == Key(3) {
			return errDown
		}
		return nil
	}
	w.store.mu.Unlock()
	got, err := l.Append(t.Context(), note("b"))
	require.Nil(t, got)
	require.ErrorIs(t, err, ErrUnavailable)
	require.NotErrorIs(t, err, ErrBehind)
	require.NotNil(t, w.store.at(Key(3)), "the block was written")

	w.store.mu.Lock()
	w.store.failGet = nil
	w.store.mu.Unlock()
	got, err = l.Append(t.Context(), note("c"))
	require.NoError(t, err)
	require.EqualValues(t, 4, got.Block)
	require.Len(t, chain(t, w.options().Reader), 4)
	require.NotContains(t, w.alerts.all(), "raised "+DamagedAlert)
}

func TestAppend_LostAnswerOfAWriteIsFoundByReading(t *testing.T) {
	w := newWorld(t)
	w.store.afterPut = func(string) error { return errDown }
	l := run(t, New(w.options()))
	got, err := l.Append(t.Context(), note("a"))
	require.NoError(t, err)
	require.EqualValues(t, 2, got.Block)
	require.Equal(t, 2, w.store.puts)
}

func TestAppend_AnObjectThatIsNoBlockStopsEveryWriter(t *testing.T) {
	w := newWorld(t)
	first, second := run(t, New(w.options())), run(t, New(w.options()))
	_, err := first.Append(t.Context(), note("a"))
	require.NoError(t, err)
	w.store.set(Key(3), []byte("no block\n"))
	for _, l := range []*Ledger{first, second, run(t, New(w.options()))} {
		_, err := l.Append(t.Context(), note("b"))
		require.ErrorIs(t, err, ErrBehind)
	}
	require.Equal(t, 3, w.store.count())
	require.Contains(t, w.alerts.all(), "raised "+DamagedAlert)

	w.store.set(Key(3), nil)
	_, err = first.Append(t.Context(), note("b"))
	require.NoError(t, err)
	// The end of the alert is told after the answer, and before the next call is taken up.
	_, err = first.Append(t.Context(), note("c"))
	require.NoError(t, err)
	told := w.alerts.all()
	require.Equal(t, "cleared "+DamagedAlert, told[len(told)-1])
}

func TestAppend_NewestBlocksRemoved(t *testing.T) {
	w := newWorld(t)
	l := run(t, New(w.options()))
	for i := range 5 {
		_, err := l.Append(t.Context(), note(fmt.Sprint(i)))
		require.NoError(t, err)
		w.clock.Add(2 * time.Minute)
	}
	require.EqualValues(t, 6, w.marks.mark.N)
	kept := map[string][]byte{}
	for n := int64(4); n <= 6; n++ {
		kept[Key(n)] = w.store.at(Key(n))
		w.store.set(Key(n), nil)
	}
	puts := w.store.puts
	for _, l := range []*Ledger{l, run(t, New(w.options()))} {
		_, err := l.Append(t.Context(), note("z"))
		require.ErrorIs(t, err, ErrBehind)
		require.ErrorContains(t, err, "ledger_behind")
	}
	require.Equal(t, 3, w.store.count())
	require.Equal(t, puts, w.store.puts, "nothing was written")

	for key, b := range kept {
		w.store.set(key, b)
	}
	got, err := l.Append(t.Context(), note("z"))
	require.NoError(t, err)
	require.EqualValues(t, 7, got.Block)
}

// A copy that has not seen the newest blocks learns of them from the mark of another.
func TestAppend_ACopyThatKnowsLessSeesTheMark(t *testing.T) {
	w := newWorld(t)
	slow := New(w.options())
	slow.Look(t.Context())
	fast := run(t, New(w.options()))
	for i := range 3 {
		w.clock.Add(2 * time.Minute)
		_, err := fast.Append(t.Context(), note(fmt.Sprint(i)))
		require.NoError(t, err)
	}
	for n := int64(2); n <= 4; n++ {
		w.store.set(Key(n), nil)
	}
	require.ErrorIs(t, slow.follow(t.Context()), ErrBehind)
}

func TestLook_WritesALostMarkAgain(t *testing.T) {
	w := newWorld(t)
	l := New(w.options())
	l.Look(t.Context())
	was := *w.marks.mark
	w.marks.mark = nil
	w.clock.Add(time.Second)
	l.Look(t.Context())
	require.Equal(t, was, *w.marks.mark)
	require.Equal(t, 1, w.store.count())
}

func TestAppend_ABlockInTheMiddleIsMissing(t *testing.T) {
	w := newWorld(t)
	l := run(t, New(w.options()))
	for i := range 3 {
		_, err := l.Append(t.Context(), note(fmt.Sprint(i)))
		require.NoError(t, err)
	}
	w.marks.mu.Lock()
	w.marks.mark = nil
	w.marks.mu.Unlock()
	w.store.set(Key(2), nil)
	_, err := run(t, New(w.options())).Append(t.Context(), note("b"))
	require.ErrorIs(t, err, ErrBehind)
	require.Nil(t, w.store.at(Key(2)), "the hole is not filled")
}

func TestAppend_AnotherBlockAtTheMark(t *testing.T) {
	w := newWorld(t)
	_, err := run(t, New(w.options())).Append(t.Context(), note("a"))
	require.NoError(t, err)
	w.marks.mark = &domain.Mark{Epoch: 1, N: 2, Hash: record.HashOf([]byte("another")).String()}
	_, err = run(t, New(w.options())).Append(t.Context(), note("b"))
	require.ErrorIs(t, err, ErrBehind)
	require.Equal(t, 2, w.store.count())
	require.Contains(t, w.alerts.all(), "raised "+DamagedAlert)
}

// A copy that is ahead of the mark looks up the block of the mark.
func TestAppend_TheBlockOfAnOlderMark(t *testing.T) {
	for name, c := range map[string]struct {
		change func(w *world, other []byte)
		want   error
		raised bool
	}{
		"gone":      {func(w *world, _ []byte) { w.store.set(Key(3), nil) }, ErrBehind, true},
		"exchanged": {func(w *world, other []byte) { w.store.set(Key(3), other) }, ErrBehind, true},
		"newer":     {func(w *world, _ []byte) { w.store.set(Key(3), []byte(ofNewer)) }, ErrBehind, true},
		"no answer": {func(w *world, _ []byte) {
			w.store.failGet = func(key string) error {
				if key == Key(3) {
					return errDown
				}
				return nil
			}
		}, ErrUnavailable, false},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			l := New(w.options())
			l.Look(t.Context())
			for i := range 4 {
				require.NoError(t, l.follow(t.Context()))
				_, ours, err := l.put(t.Context(), entriesOf(t, fmt.Sprint(i)))
				require.NoError(t, err)
				require.True(t, ours)
			}
			b, err := w.options().Block(t.Context(), 3)
			require.NoError(t, err)
			w.marks.mark = &domain.Mark{Epoch: 1, N: 3, Hash: b.Hash.String()}
			b.At++
			other, err := seal(b.Header, b.Entries, w.sign)
			require.NoError(t, err)
			c.change(w, other)
			err = l.follow(t.Context())
			require.ErrorIs(t, err, c.want)
			require.NotErrorIs(t, err, ErrNewer)
			l.tell(t.Context(), err)
			require.Equal(t, c.raised, slices.Contains(w.alerts.all(), "raised "+DamagedAlert))
		})
	}
}

// Whoever has the keys can sign another block. A copy that knows the first one sees the exchange.
func TestAppend_TheNewestBlockIsExchanged(t *testing.T) {
	for name, change := range map[string]func(b *Block, sign []record.Signer) ([]byte, error){
		"signed": func(b *Block, sign []record.Signer) ([]byte, error) { return seal(b.Header, entriesOf(t, "b"), sign) },
		"newer":  func(*Block, []record.Signer) ([]byte, error) { return []byte(ofNewer), nil },
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			l := run(t, New(w.options()))
			_, err := l.Append(t.Context(), note("a"))
			require.NoError(t, err)
			b, err := w.options().Block(t.Context(), 2)
			require.NoError(t, err)
			other, err := change(b, w.sign)
			require.NoError(t, err)
			w.store.set(Key(2), other)
			_, err = l.Append(t.Context(), note("c"))
			require.ErrorIs(t, err, ErrBehind)
			require.NotErrorIs(t, err, ErrNewer)
			require.Equal(t, 2, w.store.count())
			require.Contains(t, w.alerts.all(), "raised "+DamagedAlert)
		})
	}
}

// ofNewer is an object that says it was made by a newer version.
const ofNewer = `{"n":3,"schema":"vor-receipt/v2","what":"is not known"}` + "\n"

// A copy that begins at the mark cannot tell whether the claim is true.
func TestAppend_ACopyBeginsAtABlockOfANewerVersion(t *testing.T) {
	w := newWorld(t)
	New(w.options()).Look(t.Context())
	w.store.set(Key(1), []byte(ofNewer))
	told := w.alerts.all()
	_, err := run(t, New(w.options())).Append(t.Context(), note("a"))
	require.ErrorIs(t, err, ErrNewer)
	require.Equal(t, 1, w.store.count())
	require.Equal(t, told, w.alerts.all())
}

func TestAppend_ABlockOfANewerVersionStopsEveryWriter(t *testing.T) {
	w := newWorld(t)
	first := run(t, New(w.options()))
	_, err := first.Append(t.Context(), note("a"))
	require.NoError(t, err)
	w.store.set(Key(3), []byte(ofNewer))
	for _, l := range []*Ledger{first, run(t, New(w.options()))} {
		_, err := l.Append(t.Context(), note("b"))
		require.ErrorIs(t, err, ErrNewer)
		require.NotErrorIs(t, err, ErrBehind)
		require.NotErrorIs(t, err, ErrUnavailable)
	}
	require.Equal(t, 3, w.store.count())
	require.NotContains(t, w.alerts.all(), "raised "+DamagedAlert)
}

// A later version writes entries that this one does not know. This one reads them and builds on them.
func TestAppend_EntriesOfALaterVersion(t *testing.T) {
	w := newWorld(t)
	text := func(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }
	var later []Entry
	for _, v := range []record.Value{
		record.ObjectValue(text("kind", "witness"), text("seen", "by another")),
		record.ObjectValue(text("kind", kindIdle)),
		record.ObjectValue(text("kind", kindIdle), text("why", "a member that is new")),
	} {
		e, err := NewEntry(v)
		require.NoError(t, err)
		later = append(later, e)
	}
	first := New(w.options())
	first.Look(t.Context())
	_, ours, err := first.put(t.Context(), later)
	require.NoError(t, err)
	require.True(t, ours)

	var seen []int
	judged := 0
	o := w.options()
	o.Seen = func(_ context.Context, b *Block) error { seen = append(seen, b.Unknown()); return nil }
	o.Judge = func(calls [][]Entry) []error {
		judged++
		return make([]error, len(calls))
	}
	l := New(o)
	ctx, stop := context.WithCancel(t.Context())
	go l.Run(ctx)
	got, err := l.Append(t.Context(), note("a"))
	stop()
	<-l.done
	require.NoError(t, err)
	require.EqualValues(t, 3, got.Block)
	require.Equal(t, []int{0, 2, 0}, seen)
	require.Equal(t, 1, judged)
	require.Len(t, chain(t, w.options().Reader), 3)
	require.NotContains(t, w.alerts.all(), "raised "+DamagedAlert)
}

func TestAppend_AJudgeThatForgetsACall(t *testing.T) {
	w := newWorld(t)
	o := w.options()
	o.Judge = func([][]Entry) []error { return nil }
	_, err := run(t, New(o)).Append(t.Context(), note("a"))
	require.ErrorIs(t, err, ErrDropped)
}

func TestAppend_WhatNoLongerFitsIsDropped(t *testing.T) {
	w := newWorld(t)
	reason := errors.New("the sender is retired")
	var mu sync.Mutex
	var seen []int64
	o := w.options()
	o.Seen = func(_ context.Context, b *Block) error {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, b.N)
		return nil
	}
	o.Judge = func(calls [][]Entry) []error {
		out := make([]error, len(calls))
		for i, c := range calls {
			for _, e := range c {
				if id, _ := e.Value.Get("id").Text(); strings.HasSuffix(id, "bad") {
					out[i] = reason
				}
			}
		}
		return out
	}
	l := run(t, New(o))
	_, err := l.Append(t.Context(), note("g"), note("bad"))
	require.ErrorIs(t, err, ErrDropped)
	require.ErrorIs(t, err, reason)
	require.Equal(t, 1, w.store.count(), "a call without an entry left writes no block")
	_, err = l.Append(t.Context(), note("g"))
	require.NoError(t, err)
	// A block of another copy is seen before anything is judged against it.
	_, err = run(t, New(w.options())).Append(t.Context(), note("x"))
	require.NoError(t, err)
	_, err = l.Append(t.Context(), note("g"))
	require.NoError(t, err)
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []int64{1, 2, 3, 4}, seen)
}

func TestFollow_AnswersWhenTheBlocksOfOthersAreRead(t *testing.T) {
	w := newWorld(t)
	var newest atomic.Int64
	fail := atomic.Bool{}
	o := w.options()
	o.Seen = func(_ context.Context, b *Block) error {
		if fail.Load() {
			return errDown
		}
		newest.Store(b.N)
		return nil
	}
	l := run(t, New(o))
	require.NoError(t, l.Follow(t.Context()))
	require.EqualValues(t, 1, newest.Load())
	fail.Store(true)
	_, err := run(t, New(w.options())).Append(t.Context(), note("x"))
	require.NoError(t, err)
	require.ErrorIs(t, l.Follow(t.Context()), errDown)
	_, err = l.Append(t.Context(), note("g"))
	require.ErrorIs(t, err, errDown, "nothing is written over a block that was not taken up")
	require.Equal(t, 2, w.store.count())
	fail.Store(false)
	require.NoError(t, l.Follow(t.Context()))
	require.EqualValues(t, 2, newest.Load(), "the block is given again")
}

func TestAppend_WithoutTheDigestOfTheSendersNothingIsWritten(t *testing.T) {
	w := newWorld(t)
	o := w.options()
	o.Senders = func([]Entry) (record.Hash, error) { return record.Hash{}, errDown }
	_, err := run(t, New(o)).Append(t.Context(), note("a"))
	require.ErrorIs(t, err, errDown)
	require.Zero(t, w.store.count())
}

func TestAppend_RefusesWhatIsNotForCallers(t *testing.T) {
	w := newWorld(t)
	l := run(t, New(w.options()))
	kind := func(k string) record.Value { return record.ObjectValue(record.Field("kind", record.TextValue(k))) }
	many := make([]record.Value, maxEntries+1)
	for i := range many {
		many[i] = note("a")
	}
	for name, entries := range map[string][]record.Value{
		"none": nil, "epoch": {kind("epoch")}, "idle": {kind("idle")}, "no kind": {record.ObjectValue()}, "empty kind": {kind("")},
		"no object": {record.TextValue("a")}, "too many": many, "too large": {record.ObjectValue(record.Field("kind", record.TextValue("load")),
			record.Field("data", record.TextValue(strings.Repeat("aaaa", maxBytes/4))))},
	} {
		_, err := l.Append(t.Context(), entries...)
		require.ErrorIs(t, err, ErrRefused, name)
	}
	// Written out, so that a kind that falls out of the list is noticed.
	want := []string{"retention", "hold", "release", "clock", "timestamp", "access", "review", "alert", "setting", "writer",
		"copy", "witness", "tree", "renewal", "repaired"}
	require.ElementsMatch(t, want, reserved)
	for _, k := range want {
		_, err := l.Append(t.Context(), kind(k))
		require.ErrorIs(t, err, ErrRefused, k)
	}
	text := func(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }
	for name, v := range map[string]record.Value{
		"an unknown kind":       kind("diary"),
		"a sentence as a kind":  kind("Anna left the company"),
		"an unknown member":     record.ObjectValue(append(note("a").Members(), text("why", "Anna left"))...),
		"a member is missing":   kind("note"),
		"a name for an id":      rawNote("Anna"),
		"a sentence for an id":  rawNote("not_Anna left the company now"),
		"letters for an id":     rawNote("not_AnnaSmithLeftBecauseOfIlln"),
		"another prefix":        rawNote("anna_00000000000000000000000000"),
		"a number for an id":    record.ObjectValue(text("kind", "note"), record.Field("id", record.WholeValue(1))),
		"a sentence for base64": record.ObjectValue(text("kind", "load"), text("data", "Anna left the company, and nobody knows why")),
		"a word like base64":    record.ObjectValue(text("kind", "load"), text("data", "Anna")),
	} {
		_, err := l.Append(t.Context(), v)
		require.ErrorIs(t, err, ErrRefused, name)
		require.NotContains(t, err.Error(), "Anna", name)
	}
	require.LessOrEqual(t, w.store.count(), 1, "nothing was written but the first block")
}

func TestLook_ClockHeldGapAndIdle(t *testing.T) {
	w := newWorld(t)
	l := New(w.options())
	l.Look(t.Context())
	newest := func() *Block {
		all := chain(t, w.options().Reader)
		return all[len(all)-1]
	}
	put := func() *Block {
		require.NoError(t, l.follow(t.Context()))
		b, ours, err := l.put(t.Context(), entriesOf(t, "a"))
		require.NoError(t, err)
		require.True(t, ours)
		return b
	}
	first := newest()
	require.EqualValues(t, 1, first.N)
	require.Empty(t, first.Clock)
	require.Equal(t, start, first.Time())

	w.clock.Add(-time.Minute)
	b := put()
	require.Equal(t, clockHeld, b.Clock)
	require.Equal(t, first.At, b.At)

	w.clock.Add(time.Minute + 2*time.Hour)
	require.Empty(t, put().Clock, "two hours are not more than two hours")
	w.clock.Add(2*time.Hour + time.Microsecond)
	require.Equal(t, clockGap, put().Clock)

	n := newest().N
	told := len(w.queue.Sent(indexSubject))
	w.clock.Add(time.Hour - time.Microsecond)
	l.Look(t.Context())
	require.Equal(t, n, newest().N)
	w.clock.Add(time.Microsecond)
	l.Look(t.Context())
	b = newest()
	require.Equal(t, n+1, b.N)
	require.Len(t, b.Entries, 1)
	require.Equal(t, `{"kind":"idle"}`, string(b.Entries[0].Line))
	l.Look(t.Context())
	require.Equal(t, n+1, newest().N)
	sent := w.queue.Sent(indexSubject)
	require.Len(t, sent, told+1)
	require.JSONEq(t, fmt.Sprintf(`{"n":%d}`, n+1), string(sent[told].Data))
}

func TestMark_AtMostOnceAMinute(t *testing.T) {
	w := newWorld(t)
	l := run(t, New(w.options()))
	for i := range 5 {
		_, err := l.Append(t.Context(), note(fmt.Sprint(i)))
		require.NoError(t, err)
	}
	require.Equal(t, 1, w.marks.sets)
	require.EqualValues(t, 1, w.marks.mark.N)
	w.clock.Add(time.Minute)
	_, err := l.Append(t.Context(), note("b"))
	require.NoError(t, err)
	require.Equal(t, 2, w.marks.sets)
}

func TestIndex_IsToldOfEachBlockAndFailsNothing(t *testing.T) {
	w := newWorld(t)
	o := w.options()
	l := New(o)
	ctx, stop := context.WithCancel(t.Context())
	go l.Run(ctx)
	_, err := l.Append(t.Context(), note("a"))
	require.NoError(t, err)
	stop()
	<-l.done
	var got []string
	for _, m := range w.queue.Sent(indexSubject) {
		got = append(got, string(m.Data))
	}
	require.Equal(t, []string{`{"n":1}`, `{"n":2}`}, got)
	_, err = l.Append(t.Context(), note("a"))
	require.ErrorIs(t, err, ErrStopped)

	w.queue.SetDown(true)
	_, err = run(t, New(o)).Append(t.Context(), note("b"))
	require.NoError(t, err)
}

func TestAppend_TakesAPersonAsAReferenceOnly(t *testing.T) {
	w := newWorld(t)
	l := run(t, New(w.options()))
	person := func(ref, commit string, more ...record.Member) record.Value {
		return record.ObjectValue(append([]record.Member{record.Field("kind", record.TextValue(KindPerson)),
			record.Field("ref", record.TextValue(ref)), record.Field("commit", record.TextValue(commit))}, more...)...)
	}
	const ref = "vp_01kdhs8c4e2v7m9qxw3tzr5b6n"
	commit := record.HashOf([]byte("a")).String()
	_, err := l.Append(t.Context(), person(ref, commit))
	require.NoError(t, err)
	for name, v := range map[string]record.Value{
		"an id":        person("usr_01kdhs8c4e2v7m9qxw3tzr5b6n", commit),
		"a name":       person("Anna", commit),
		"no hash":      person(ref, "Anna"),
		"a name aside": person(ref, commit, record.Field("name", record.TextValue("Anna"))),
	} {
		_, err := l.Append(t.Context(), v)
		require.ErrorIs(t, err, ErrRefused, name)
	}
}

func TestReader_GivesTheBlocksAfterANumber(t *testing.T) {
	w := newWorld(t)
	l := run(t, New(w.options()))
	for _, id := range []string{"a", "b", "c"} {
		_, err := l.Append(t.Context(), note(id))
		require.NoError(t, err)
	}
	r := w.options().Reader
	read := func(n int64) (out []int64, err error) {
		err = r.Blocks(t.Context(), n, func(b *Block) error { out = append(out, b.N); return nil })
		return out, err
	}
	got, err := read(0)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2, 3, 4}, got)
	got, err = read(2)
	require.NoError(t, err)
	require.Equal(t, []int64{3, 4}, got)
	got, err = read(4)
	require.NoError(t, err)
	require.Empty(t, got)
	delete(w.store.objects, Key(3))
	got, err = read(0)
	require.ErrorIs(t, err, ErrBehind)
	require.Equal(t, []int64{1, 2}, got)
}
