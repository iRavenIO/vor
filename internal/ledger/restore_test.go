package ledger

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/domain"
)

func owner() record.Value {
	return record.ObjectValue(record.Field("kind", record.TextValue("person")), record.Field("ref", record.TextValue("vp_"+"01k3x0m8r2t4v6y8a0c2e4g6j8")))
}

// copyOf gives the options of a copy that knows every epoch.
func (w *world) copyOf(e *elsewhere) Options {
	o := w.two()
	o.Newest, o.Later = e, e
	return o
}

func (w *world) append(t *testing.T, l *Ledger, id string) *Receipt {
	t.Helper()
	got, err := l.Append(t.Context(), note(id))
	require.NoError(t, err)
	return got
}

func markOf(t *testing.T, w *world, signed []byte) domain.Mark {
	t.Helper()
	h, hash, err := openHeader(signed, w.keys)
	require.NoError(t, err)
	return domain.Mark{Epoch: h.Epoch, N: h.N, Hash: hash.String()}
}

// An older copy of the store is put back. Each place that alone knows of the later blocks leads to the same: every copy
// stops, an owner accepts, every copy begins again, and the ledger goes on in a new epoch.
func TestRestore_AnOlderCopyIsAccepted(t *testing.T) {
	for _, teller := range []string{"the mark", "the cache", "a sender", "a running copy"} {
		t.Run(teller, func(t *testing.T) {
			w, e := newWorld(t), &elsewhere{}
			old := run(t, New(w.copyOf(e)))
			var receipts []*Receipt
			for i := range 5 {
				receipts = append(receipts, w.append(t, old, fmt.Sprint(i)))
			}
			newest := markOf(t, w, receipts[4].Header)
			w.cutTo(3)
			w.marks.mark = nil
			switch teller {
			case "the mark":
				w.marks.mark, e.newest = &newest, ""
			case "a sender", "a running copy":
				e.newest = ""
			}
			first, second := run(t, New(w.copyOf(e))), run(t, New(w.copyOf(e)))
			switch teller {
			case "a sender":
				require.ErrorIs(t, first.Known(t.Context(), receipts[4].Header), ErrBehind)
			case "a running copy":
				require.ErrorIs(t, old.Follow(t.Context()), ErrBehind)
			}
			for _, l := range []*Ledger{old, first, second} {
				require.ErrorIs(t, l.Follow(t.Context()), ErrBehind)
			}
			require.Equal(t, 3, w.store.count())

			got, err := first.Restore(t.Context(), owner())
			require.NoError(t, err)
			require.EqualValues(t, 4, got.N)
			require.EqualValues(t, 2, got.Epoch)
			require.Equal(t, []domain.Mark{newest}, got.Behind)
			entry := got.Entries[0].Value
			text := func(v record.Value, name string) string { s, _ := v.Get(name).Text(); return s }
			require.Equal(t, "vp_01k3x0m8r2t4v6y8a0c2e4g6j8", text(entry.Get("by"), "ref"))
			require.Len(t, entry.Get("previous").Items(), 2)
			require.Equal(t, newest.Hash, text(entry.Get("behind").Items()[0], "hash"))

			// Each copy ends, also one that had read nothing of what is gone: its tables may speak of it.
			<-first.done
			require.True(t, first.Restarted())
			require.ErrorIs(t, old.Follow(t.Context()), ErrBehind)
			<-old.done
			require.True(t, old.Restarted())
			require.ErrorIs(t, second.Follow(t.Context()), ErrBehind)
			<-second.done
			require.True(t, second.Restarted())

			l := run(t, New(w.copyOf(e)))
			after := w.append(t, l, "z")
			require.EqualValues(t, 5, after.Block)
			require.EqualValues(t, 2, markOf(t, w, after.Header).Epoch)
			all, err := numbersOf(l.o.Reader, 0)
			require.NoError(t, err)
			require.Equal(t, []int64{1, 2, 3, 4, 5}, all)
			_, err = l.Restore(t.Context(), owner())
			require.ErrorIs(t, err, ErrWhole)
			require.False(t, l.Restarted())

			// What is known of before the restore leaves the service open, and so does a header of the chain.
			for i, r := range receipts {
				require.NoError(t, l.Known(t.Context(), r.Header), i)
			}
			require.NoError(t, l.Known(t.Context(), got.Signed))
			w.append(t, l, "y")
		})
	}
}

// A header of an epoch that ended because its keys were stolen proves nothing, also below the beginning of the next one.
func TestKnown_OfAnEpochWhoseKeysWereStolen(t *testing.T) {
	for reason, open := range map[string]bool{"stolen": true, "lost": true, "changed": false} {
		w, e := newWorld(t), &elsewhere{}
		l := run(t, New(w.copyOf(e)))
		w.append(t, l, "a")
		third := w.append(t, l, "b")
		// Another block 3 stands in the store than the one that the header names.
		w.cutTo(2)
		w.marks.mark, e.newest = nil, ""
		b, err := l.o.Block(t.Context(), 2)
		require.NoError(t, err)
		w.clock.Add(1)
		next := run(t, New(w.copyOf(e)))
		w.append(t, next, "c")
		b, err = next.o.Block(t.Context(), b.N+1)
		require.NoError(t, err)
		w.begin(t, restoring{n: 4, prev: b.Hash, reason: reason})
		err = next.Known(t.Context(), third.Header)
		require.Equal(t, open, err == nil, "%s: %v", reason, err)
	}
}

// Objects that are no blocks stay, and the new block takes the number after them.
func TestRestore_PassesObjectsThatAreNoBlocks(t *testing.T) {
	w, e := newWorld(t), &elsewhere{}
	l := run(t, New(w.copyOf(e)))
	w.append(t, l, "a")
	third := w.append(t, l, "b")
	w.append(t, l, "c")
	junk := []byte("no block")
	w.store.set(Key(3), junk)
	w.marks.mark = nil
	l = run(t, New(w.copyOf(e)))
	require.ErrorIs(t, l.Follow(t.Context()), ErrBehind)
	before := w.store.at(Key(4))

	got, err := l.Restore(t.Context(), owner())
	require.NoError(t, err)
	require.EqualValues(t, 5, got.N)
	require.Equal(t, []Skip{{3, digestOfObject(junk)}, {4, digestOfObject(before)}}, got.Skipped())
	require.Equal(t, junk, w.store.at(Key(3)))
	require.Equal(t, before, w.store.at(Key(4)))

	next := run(t, New(w.copyOf(e)))
	require.NoError(t, next.Known(t.Context(), third.Header), "a header of a number that was passed")
	require.EqualValues(t, 6, w.append(t, next, "d").Block)
	all, err := numbersOf(next.o.Reader, 0)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2, 5, 6}, all)
}

// The epoch of a restore is above every one that is known, also above those that the restored store has never seen.
func TestRestore_ASecondOne(t *testing.T) {
	w, e := newWorld(t), &elsewhere{}
	l := run(t, New(w.copyOf(e)))
	for i := range 4 {
		w.append(t, l, fmt.Sprint(i))
	}
	w.cutTo(3)
	_, err := l.Restore(t.Context(), owner())
	require.NoError(t, err)
	l = run(t, New(w.copyOf(e)))
	known := w.append(t, l, "x")
	w.cutTo(2)
	// The database was put back too. Only a sender knows of epoch 2.
	w.marks.mark, e.newest, e.later = nil, "", nil
	l = run(t, New(w.copyOf(e)))
	require.ErrorIs(t, l.Known(t.Context(), known.Header), ErrBehind)
	got, err := l.Restore(t.Context(), owner())
	require.NoError(t, err)
	require.EqualValues(t, 3, got.Epoch)
	require.EqualValues(t, 3, got.N)
	l = run(t, New(w.copyOf(e)))
	w.append(t, l, "y")
	require.NoError(t, l.Known(t.Context(), known.Header))
}

func TestRestore_WhatItCannotDo(t *testing.T) {
	w, e := newWorld(t), &elsewhere{}
	l := run(t, New(w.copyOf(e)))
	for i := range 4 {
		w.append(t, l, fmt.Sprint(i))
	}
	_, err := l.Restore(t.Context(), owner())
	require.ErrorIs(t, err, ErrWhole)
	third := w.store.at(Key(3))
	w.store.set(Key(3), nil)
	_, err = l.Restore(t.Context(), owner())
	require.ErrorIs(t, err, ErrCannotPass, "a number is missing and later ones are there")
	w.store.set(Key(3), third)
	e.down = true
	_, err = l.Restore(t.Context(), owner())
	require.ErrorIs(t, err, ErrUnavailable, "what the cache knows would be missing in the entry for good")
	e.down = false
	for n := int64(6); n <= 6+maxSkipped; n++ {
		w.store.set(Key(n), []byte("x"))
	}
	_, err = l.Restore(t.Context(), owner())
	require.ErrorIs(t, err, ErrCannotPass)
	require.False(t, l.Restarted())
	w.store.set(Key(6+maxSkipped), nil)
	got, err := l.Restore(t.Context(), owner())
	require.NoError(t, err)
	require.Len(t, got.Skipped(), maxSkipped)
}

// Two owners accept at once. One entry is written, and the other is told that nothing is behind any more.
func TestRestore_TwoAtOnce(t *testing.T) {
	w, e := newWorld(t), &elsewhere{}
	l := run(t, New(w.copyOf(e)))
	for i := range 4 {
		w.append(t, l, fmt.Sprint(i))
	}
	w.cutTo(2)
	copies := []*Ledger{run(t, New(w.copyOf(e))), run(t, New(w.copyOf(e)))}
	faults := make([]error, len(copies))
	var all sync.WaitGroup
	for i, l := range copies {
		all.Go(func() { _, faults[i] = l.Restore(context.Background(), owner()) })
	}
	all.Wait()
	if faults[0] != nil {
		faults[0], faults[1] = faults[1], faults[0]
	}
	require.NoError(t, faults[0])
	require.ErrorIs(t, faults[1], ErrWhole)
	require.Equal(t, 3, w.store.count())
}

// The search gives what reading everything gives.
func TestBegins(t *testing.T) {
	const none = int64(0)
	for _, epochs := range [][]int64{{1}, {1, 1, 1, 1, 1}, {1, 1, 2, 2, 5}, {1, 2, 3, 4, 5, 6, 7}, {1, 1, none, none, 2, 2, none, 3}, {none, 2, 2},
		{1, 1, 1, 1, 1, 1, 1, none, none}, {1, none, none, none, none, none, none, 4}} {
		w := newWorld(t)
		for i, epoch := range epochs {
			if epoch == none {
				w.store.set(Key(int64(i+1)), []byte("no block"))
				continue
			}
			e, err := firstEntry(w.sign)
			require.NoError(t, err)
			data, err := seal(Header{At: 1, Epoch: epoch, N: int64(i + 1), Origin: "https://odin.test", Tenant: "tnt_one"}, []Entry{e}, w.sign)
			require.NoError(t, err)
			w.store.set(Key(int64(i+1)), data)
		}
		for after := int64(0); after < 8; after++ {
			want := int64(0)
			for i, epoch := range epochs {
				if epoch > after {
					want = int64(i + 1)
					break
				}
			}
			b, err := w.two().Begins(t.Context(), after)
			require.NoError(t, err)
			require.Equal(t, want == 0, b == nil, "%v after %d", epochs, after)
			if b != nil {
				require.Equal(t, want, b.N, "%v after %d", epochs, after)
			}
		}
	}
}
