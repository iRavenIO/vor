package ledger

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/vor/internal/domain"
)

// elsewhere is the cache and the table of later heads.
type elsewhere struct {
	mu     sync.Mutex
	newest string
	later  []domain.Mark
	down   bool
}

func (e *elsewhere) Newest(context.Context) (string, bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.down {
		return "", false, context.DeadlineExceeded
	}
	return e.newest, e.newest != "", nil
}

func (e *elsewhere) SetNewest(_ context.Context, signed string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.down {
		return context.DeadlineExceeded
	}
	e.newest = signed
	return nil
}

func (e *elsewhere) Later(context.Context) ([]domain.Mark, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.later), nil
}

func (e *elsewhere) AddLater(_ context.Context, m domain.Mark) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !slices.Contains(e.later, m) {
		e.later = append(e.later, m)
	}
	return nil
}

func (w *world) with(e *elsewhere) Options {
	o := w.options()
	o.Newest, o.Later = e, e
	return o
}

// cutTo takes the blocks above n out of the store, and gives what puts them back.
func (w *world) cutTo(n int64) (back func()) {
	kept := map[string][]byte{}
	for ; w.store.at(Key(n+1)) != nil; n++ {
		kept[Key(n+1)] = w.store.at(Key(n + 1))
	}
	for key := range kept {
		w.store.set(key, nil)
	}
	return func() {
		for key, b := range kept {
			w.store.set(key, b)
		}
	}
}

// five writes blocks 2 to 6 and gives their receipts.
func five(t *testing.T, w *world, e *elsewhere) (out []*Receipt) {
	t.Helper()
	l := run(t, New(w.with(e)))
	for i := range 5 {
		got, err := l.Append(t.Context(), note(fmt.Sprint(i)))
		require.NoError(t, err)
		out = append(out, got)
	}
	return out
}

// The store and the database were both put back. A sender holds a later header: then every copy stops, also one that the
// sender never spoke to, until the blocks are there again.
func TestKnown_ALaterHeaderStopsEveryCopy(t *testing.T) {
	w, e := newWorld(t), &elsewhere{}
	receipts := five(t, w, e)
	back := w.cutTo(3)
	w.marks.mark, e.newest = nil, ""
	first, second := run(t, New(w.with(e))), run(t, New(w.with(e)))
	require.NoError(t, first.Follow(t.Context()), "nothing tells them yet")
	require.NoError(t, first.Known(t.Context(), receipts[1].Header), "block 3 is there")
	require.ErrorIs(t, first.Known(t.Context(), receipts[4].Header), ErrBehind)
	puts := w.store.puts
	for _, l := range []*Ledger{first, second, run(t, New(w.with(e)))} {
		_, err := l.Append(t.Context(), note("z"))
		require.ErrorIs(t, err, ErrBehind)
	}
	require.Equal(t, puts, w.store.puts, "nothing was written")
	require.Contains(t, w.alerts.all(), "raised "+BehindAlert)
	back()
	_, err := second.Append(t.Context(), note("z"))
	require.NoError(t, err)
	require.Contains(t, w.alerts.all(), "cleared "+BehindAlert)
}

// Another block was written where the one of the header stood.
func TestKnown_AnotherBlockAtItsNumber(t *testing.T) {
	w, e := newWorld(t), &elsewhere{}
	receipts := five(t, w, e)
	w.cutTo(3)
	w.marks.mark, e.newest = nil, ""
	w.clock.Add(time.Minute)
	l := run(t, New(w.with(e)))
	_, err := l.Append(t.Context(), note("y"))
	require.NoError(t, err)
	require.ErrorIs(t, l.Known(t.Context(), receipts[2].Header), ErrBehind)
}

// A header that nobody at Vör signed stops nothing, whatever number it names.
func TestKnown_WhatProvesNothingIsIgnored(t *testing.T) {
	w, e := newWorld(t), &elsewhere{}
	receipts := five(t, w, e)
	l := run(t, New(w.with(e)))
	good := receipts[4].Header
	for name, signed := range map[string][]byte{
		"empty": {}, "no header": []byte("text"), "a higher number": bytes.Replace(good, []byte(`"n":6`), []byte(`"n":9`), 1),
		"no such epoch": bytes.Replace(good, []byte(`"epoch":1`), []byte(`"epoch":7`), 1),
		"a later form":  bytes.Replace(good, []byte(`/v1"`), []byte(`/v2"`), 1),
	} {
		require.NotEqual(t, good, signed, name)
		require.NoError(t, l.Known(t.Context(), signed), name)
	}
	require.Empty(t, e.later)
	_, err := l.Append(t.Context(), note("z"))
	require.NoError(t, err)
}

// The cache alone remembers the head. A store that is empty is not begun a second time.
func TestNewest_TheCacheAloneKnows(t *testing.T) {
	for _, left := range []int64{0, 3} {
		w, e := newWorld(t), &elsewhere{}
		receipts := five(t, w, e)
		require.Equal(t, base64.StdEncoding.EncodeToString(receipts[4].Header), e.newest)
		back := w.cutTo(left)
		w.marks.mark = nil
		l := run(t, New(w.with(e)))
		_, err := l.Append(t.Context(), note("z"))
		require.ErrorIs(t, err, ErrBehind)
		require.EqualValues(t, left, w.store.count())
		// It is remembered although the cache forgets.
		e.newest = ""
		_, err = run(t, New(w.with(e))).Append(t.Context(), note("z"))
		require.ErrorIs(t, err, ErrBehind)
		back()
		_, err = l.Append(t.Context(), note("z"))
		require.NoError(t, err)
	}
}

// A cache that is away, or that holds something else, stops nothing and is written again.
func TestNewest_ACacheThatIsNoHelp(t *testing.T) {
	w, e := newWorld(t), &elsewhere{}
	five(t, w, e)
	for i, text := range []string{"no base64", base64.StdEncoding.EncodeToString([]byte("no header"))} {
		e.newest = text
		got, err := run(t, New(w.with(e))).Append(t.Context(), note(fmt.Sprint("t", i)))
		require.NoError(t, err)
		require.Equal(t, base64.StdEncoding.EncodeToString(got.Header), e.newest)
	}
	e.down = true
	_, err := run(t, New(w.with(e))).Append(t.Context(), note("z"))
	require.NoError(t, err)
}
