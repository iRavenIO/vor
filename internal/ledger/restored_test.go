package ledger

import (
	"context"
	"crypto/sha512"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
)

// restoring is the block of an accepted restore, as a test writes it.
type restoring struct {
	n       int64
	prev    record.Hash
	skipped []Skip
	reason  string
	from    int64
}

func digestOfObject(data []byte) string {
	sum := sha512.Sum384(data)
	return record.Hash(sum).String()
}

// begin writes the block that begins epoch 2.
func (w *world) begin(t *testing.T, r restoring) {
	t.Helper()
	var skipped []record.Value
	for _, s := range r.skipped {
		skipped = append(skipped, record.ObjectValue(record.Field("digest", record.TextValue(s.Digest)), record.Field("n", record.WholeValue(s.N))))
	}
	if r.reason == "" {
		r.reason = reasonRestored
	}
	if r.from == 0 {
		r.from = r.n
	}
	previous, keys := record.ArrayValue(), record.ArrayValue()
	if r.reason != reasonRestored {
		previous, keys = record.ArrayValue(record.TextValue(w.sign[0].Public().ID()), record.TextValue(w.sign[1].Public().ID())), publicKeysOf(w.sign)
	}
	value := record.ObjectValue(record.Field("kind", record.TextValue(kindEpoch)), record.Field("reason", record.TextValue(r.reason)),
		record.Field("from", record.WholeValue(r.from)), record.Field("previous", previous), record.Field("keys", keys),
		record.Field("skipped", record.ArrayValue(skipped...)))
	line, err := value.Canonical()
	require.NoError(t, err)
	e, err := readEntry(line)
	require.NoError(t, err)
	none, err := noSenders(nil)
	require.NoError(t, err)
	data, err := seal(Header{At: w.clock.Now().UnixMicro(), Epoch: 2, N: r.n, Origin: "https://odin.test", Prev: r.prev, Senders: none,
		Tenant: "tnt_one"}, []Entry{e}, w.sign)
	require.NoError(t, err)
	w.store.set(Key(r.n), data)
}

// two gives options that know epoch 2 as well, which the same keys sign.
func (w *world) two() Options {
	o := w.options()
	o.Keys = func(context.Context, int64) (record.Keys, error) { return w.keys, nil }
	return o
}

func numbersOf(r Reader, after int64) (out []int64, err error) {
	err = r.Blocks(context.Background(), after, func(b *Block) error { out = append(out, b.N); return nil })
	return out, err
}

// Objects that are no blocks are passed only on the word of the next block, which begins an epoch and names each of them.
func TestReader_PassesWhatARestoreNames(t *testing.T) {
	w := newWorld(t)
	l := run(t, New(w.options()))
	for i := range 2 {
		_, err := l.Append(t.Context(), note(fmt.Sprint(i)))
		require.NoError(t, err)
	}
	// Block 5 is a true block of this ledger, in a place where it is none.
	junk, other := []byte("no block"), w.store.at(Key(2))
	w.store.set(Key(4), junk)
	w.store.set(Key(5), other)
	good := restoring{n: 6, prev: l.hash, skipped: []Skip{{4, digestOfObject(junk)}, {5, digestOfObject(other)}}}
	r := w.two().Reader

	_, err := numbersOf(r, 0)
	require.ErrorContains(t, err, "block 4 is damaged")
	for name, change := range map[string]func(r *restoring){
		"names none":            func(r *restoring) { r.skipped = nil },
		"names one":             func(r *restoring) { r.skipped = r.skipped[:1] },
		"names only the later":  func(r *restoring) { r.skipped = r.skipped[1:] },
		"names another digest":  func(r *restoring) { r.skipped = []Skip{r.skipped[0], {5, digestOfObject(junk)}} },
		"names another number":  func(r *restoring) { r.skipped = []Skip{r.skipped[0], {6, r.skipped[1].Digest}} },
		"names another before":  func(r *restoring) { r.prev = record.HashOf([]byte("x")) },
		"has another reason":    func(r *restoring) { r.reason = "first" },
		"begins somewhere else": func(r *restoring) { r.from = 5 },
	} {
		bad := good
		change(&bad)
		w.begin(t, bad)
		_, err := numbersOf(r, 0)
		require.ErrorContains(t, err, "block 4 is damaged", name)
		require.ErrorIs(t, err, ErrBehind, name)
	}
	w.begin(t, good)
	for after, want := range map[int64][]int64{0: {1, 2, 3, 6}, 3: {6}, 4: {6}, 5: {6}, 6: nil} {
		got, err := numbersOf(r, after)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	// The object that was passed is exchanged later.
	w.store.set(Key(4), []byte("another"))
	_, err = numbersOf(r, 0)
	require.ErrorContains(t, err, "block 4 is damaged")
	// An object that is gone is not one that was passed.
	w.store.set(Key(4), nil)
	_, err = numbersOf(r, 0)
	require.ErrorContains(t, err, "block 4 is damaged: it is missing")
}

// The very first object can be one that was passed. Then the block after it begins the chain.
func TestReader_TheFirstObjectWasPassed(t *testing.T) {
	w := newWorld(t)
	junk := []byte("no block")
	w.store.set(Key(1), junk)
	w.begin(t, restoring{n: 2, prev: record.HashOf(junk), skipped: []Skip{{1, digestOfObject(junk)}}})
	_, err := numbersOf(w.two().Reader, 0)
	require.ErrorIs(t, err, ErrBehind)
	w.begin(t, restoring{n: 2, skipped: []Skip{{1, digestOfObject(junk)}}})
	got, err := numbersOf(w.two().Reader, 0)
	require.NoError(t, err)
	require.Equal(t, []int64{2}, got)
}

// A writer that met an object in doubt reads what comes after it once, and again only when something new is there.
func TestFollow_DoesNotReadTheSameDoubtAgain(t *testing.T) {
	w := newWorld(t)
	l := run(t, New(w.two()))
	_, err := l.Append(t.Context(), note("a"))
	require.NoError(t, err)
	junk := []byte("no block")
	var skipped []Skip
	for n := int64(3); n < 13; n++ {
		w.store.set(Key(n), junk)
		skipped = append(skipped, Skip{n, digestOfObject(junk)})
	}
	reads := func() int {
		before := w.store.gets()
		require.ErrorIs(t, l.Follow(t.Context()), ErrBehind)
		return w.store.gets() - before
	}
	first := reads()
	require.Equal(t, 9, first-reads(), "nine objects after the first are not read again")
	w.clock.Add(time.Minute)
	require.Equal(t, first, reads(), "a minute later they are")
	w.begin(t, restoring{n: 13, prev: l.hash, skipped: skipped})
	require.ErrorIs(t, l.Follow(t.Context()), ErrBehind, "it begins again")
	<-l.done
	require.True(t, l.Restarted())
	require.NoError(t, run(t, New(w.two())).Follow(t.Context()))
}

// An epoch has an entry that begins it, and begins once.
func TestFollows_AnEpochIsBegun(t *testing.T) {
	before := Header{N: 4, Epoch: 1}
	entry := func(from int64) Entry {
		return Entry{Kind: kindEpoch, Value: record.ObjectValue(record.Field("from", record.WholeValue(from)))}
	}
	for _, one := range []struct {
		epoch   int64
		entries []Entry
		fits    bool
	}{{1, nil, true}, {2, nil, false}, {2, []Entry{entry(5)}, true}, {2, []Entry{entry(4)}, false}, {1, []Entry{entry(5)}, false}} {
		b := &Block{Header: Header{N: 5, Epoch: one.epoch}, Entries: one.entries}
		require.Equal(t, one.fits, b.Follows(before, record.Hash{}) == nil, "%+v", one)
	}
}
