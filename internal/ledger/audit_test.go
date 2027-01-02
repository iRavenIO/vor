package ledger

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// audited gives the faults of a walk as "number: why", and the blocks that it gave.
func audited(t *testing.T, r Reader) (Audit, []string, []int64) {
	t.Helper()
	var seen []int64
	a, err := r.Audit(t.Context(), func(b *Block) error { seen = append(seen, b.N); return nil })
	require.NoError(t, err)
	var said []string
	for _, f := range a.Faults {
		require.Equal(t, Key(f.N), f.Object)
		said = append(said, fmt.Sprintf("%d: %v", f.N, f.Why))
	}
	return a, said, seen
}

// The walk names every fault and goes on after each.
func TestAudit_NamesEveryFault(t *testing.T) {
	w := newWorld(t)
	l := run(t, New(w.options()))
	for i := range 8 {
		_, err := l.Append(t.Context(), note(fmt.Sprint(i)))
		require.NoError(t, err)
	}
	a, said, seen := audited(t, l.o.Reader)
	require.Empty(t, said)
	require.EqualValues(t, 9, a.Through)
	require.Equal(t, []int64{1, 2, 3, 4, 5, 6, 7, 8, 9}, seen)

	changed := w.store.at(Key(3))
	changed[len(changed)-4] ^= 1
	w.store.set(Key(3), changed)
	w.store.set(Key(5), nil)
	w.store.set(Key(6), nil)
	w.store.set(Key(8), w.store.at(Key(2)))
	a, said, seen = audited(t, l.o.Reader)
	require.EqualValues(t, 9, a.Through)
	require.Equal(t, []int64{1, 2, 4, 7, 9}, seen, "a good block after a fault is still looked at")
	require.Len(t, said, 3, "%v", said)
	for i, n := range []string{"3: ", "5: ", "8: "} {
		require.True(t, strings.HasPrefix(said[i], n), said[i])
	}

	// A block that goes missing between the list and the read is a fault too, and a store that is away is none.
	w.store.failGet = func(key string) error {
		if key == Key(9) {
			return errors.New("away")
		}
		return nil
	}
	_, err := l.o.Audit(t.Context(), func(*Block) error { return nil })
	require.ErrorIs(t, err, ErrUnavailable)
}

// A true block of another ledger with the right number does not fit into the chain.
func TestAudit_ABlockOfAnotherLedger(t *testing.T) {
	w, other := newWorld(t), newWorld(t)
	l, m := run(t, New(w.options())), run(t, New(other.options()))
	for i := range 3 {
		_, err := l.Append(t.Context(), note(fmt.Sprint(i)))
		require.NoError(t, err)
		_, err = m.Append(t.Context(), note(fmt.Sprint(i+5)))
		require.NoError(t, err)
	}
	w.store.set(Key(3), other.store.at(Key(3)))
	_, said, _ := audited(t, l.o.Reader)
	require.Len(t, said, 2, "%v", said)
	require.Contains(t, said[0], "3: ")
	require.Contains(t, said[1], "4: ")
}

// What a restore passed is no fault, and the walk says which objects those are.
func TestAudit_WhatARestorePassed(t *testing.T) {
	w := newWorld(t)
	l := run(t, New(w.options()))
	for i := range 2 {
		_, err := l.Append(t.Context(), note(fmt.Sprint(i)))
		require.NoError(t, err)
	}
	junk, other := []byte("no block"), w.store.at(Key(2))
	w.store.set(Key(4), junk)
	w.store.set(Key(5), other)
	good := restoring{n: 6, prev: l.hash, skipped: []Skip{{4, digestOfObject(junk)}, {5, digestOfObject(other)}}}
	w.begin(t, good)
	a, said, seen := audited(t, w.two().Reader)
	require.Empty(t, said)
	require.Equal(t, map[int64]bool{4: true, 5: true}, a.Passed)
	require.Equal(t, []int64{1, 2, 3, 6}, seen)

	good.skipped[1].Digest = digestOfObject(junk)
	w.begin(t, good)
	a, said, _ = audited(t, w.two().Reader)
	require.Equal(t, map[int64]bool{4: true}, a.Passed)
	require.NotEmpty(t, said)
	require.Contains(t, said[0], "5: ")
}
