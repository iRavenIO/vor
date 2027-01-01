package segment

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// timed gives a world whose store tells when it took an object, by the clock of the world.
func timed() *world {
	w := newWorld()
	w.objects.now = w.clock.Now
	return w
}

func TestWaiting_ListsTheSegmentsOfASenderByStream(t *testing.T) {
	w := timed()
	k := w.store()
	ctx := t.Context()
	got, err := k.Waiting(ctx, one.Device)
	require.NoError(t, err)
	require.Empty(t, got)

	a, err := k.Write(ctx, Waiting, one, start, content(1, "a", "b"))
	require.NoError(t, err)
	b, err := k.Write(ctx, Waiting, one, start, content(3, "c"))
	require.NoError(t, err)
	c, err := k.Write(ctx, Waiting, two, start, content(9, "d"))
	require.NoError(t, err)
	// A held segment, a segment of another sender and an object with another name are not listed.
	_, err = k.Write(ctx, Held, one, start, content(1, "a"))
	require.NoError(t, err)
	other := Stream{Owner: one.Owner, Device: "1b7e1c52-7d0b-4c39-9a51-2f6f1f0a7c11", ID: one.ID}
	_, err = k.Write(ctx, Waiting, other, start, content(1, "a"))
	require.NoError(t, err)
	w.objects.objects["wait/"+one.Device+"/"+one.ID+"/notes.txt"] = []byte("x")
	w.objects.objects["wait/"+one.Device+"/stray.seg"] = []byte("x")

	for _, page := range []int{0, 1, 2} {
		w.objects.page = page
		got, err = k.Waiting(ctx, one.Device)
		require.NoError(t, err)
		require.Len(t, got, 2)
		require.Equal(t, []Waited{
			{Object: a.Object, First: 1, Last: 2, Size: int64(len(w.objects.objects[a.Object])), Modified: start},
			{Object: b.Object, First: 3, Last: 3, Size: int64(len(w.objects.objects[b.Object])), Modified: start},
		}, got[one.ID])
		require.Equal(t, c.Object, got[two.ID][0].Object)
	}
	_, err = k.Waiting(ctx, "../"+one.Device)
	require.ErrorIs(t, err, ErrRefused)
	w.objects.down = true
	_, err = k.Waiting(ctx, one.Device)
	require.ErrorIs(t, err, ErrUnavailable)
}

func TestReadWaiting(t *testing.T) {
	w := timed()
	k := w.store()
	ctx := t.Context()
	wrote, err := k.Write(ctx, Waiting, one, start, content(4, "a", "b"))
	require.NoError(t, err)
	listed, err := k.Waiting(ctx, one.Device)
	require.NoError(t, err)
	is := listed[one.ID][0]
	got, err := k.ReadWaiting(ctx, one, is)
	require.NoError(t, err)
	require.Equal(t, content(4, "a", "b"), got)

	// The store took it in the month after, or the month before, the one that Vör wrote it in.
	for _, at := range []time.Time{time.Date(2027, 1, 1, 0, 0, 1, 0, time.UTC), time.Date(2026, 11, 30, 23, 59, 59, 0, time.UTC), {}} {
		is.Modified = at
		got, err = k.ReadWaiting(ctx, one, is)
		require.NoError(t, err, at)
		require.Equal(t, int64(4), got.First)
	}
	// Two months away is no key of it.
	is.Modified = time.Date(2027, 2, 1, 0, 0, 0, 0, time.UTC)
	_, err = k.ReadWaiting(ctx, one, is)
	require.ErrorIs(t, err, ErrKeyGone)
	is.Modified = start

	// Of another stream, a held segment, and one that is gone.
	_, err = k.ReadWaiting(ctx, two, is)
	require.ErrorIs(t, err, ErrDamaged)
	held, err := k.Write(ctx, Held, one, start, content(4, "a"))
	require.NoError(t, err)
	_, err = k.ReadWaiting(ctx, one, Waited{Object: held.Object, Modified: start})
	require.ErrorIs(t, err, ErrRefused)
	require.NoError(t, k.Remove(ctx, wrote.Object))
	_, err = k.ReadWaiting(ctx, one, is)
	require.ErrorIs(t, err, ErrMissing)
	w.objects.down = true
	_, err = k.ReadWaiting(ctx, one, is)
	require.ErrorIs(t, err, ErrUnavailable)
}

func TestRemove_OnlyWhatWaits(t *testing.T) {
	w := timed()
	k := w.store()
	ctx := t.Context()
	held, err := k.Write(ctx, Held, one, start, content(1, "a"))
	require.NoError(t, err)
	waits, err := k.Write(ctx, Waiting, one, start, content(2, "b"))
	require.NoError(t, err)
	for _, object := range []string{held.Object, held.Key, "wait/../" + held.Object, "wait/" + one.Device + "/x.key", "", "block/1"} {
		require.ErrorIs(t, k.Remove(ctx, object), ErrRefused, object)
	}
	require.Contains(t, w.objects.objects, held.Object)
	require.Contains(t, w.objects.objects, held.Key)
	require.NoError(t, k.Remove(ctx, waits.Object))
	require.NotContains(t, w.objects.objects, waits.Object)
	require.NoError(t, k.Remove(ctx, waits.Object), "one that is gone already")
	w.objects.down = true
	require.ErrorIs(t, k.Remove(ctx, waits.Object), ErrUnavailable)
}

func TestRemoveOld_AfterSevenDaysAndNeverAHeldOne(t *testing.T) {
	w := timed()
	k := w.store()
	ctx := t.Context()
	held, err := k.Write(ctx, Held, one, w.clock.Now(), content(1, "a"))
	require.NoError(t, err)
	old, err := k.Write(ctx, Waiting, one, w.clock.Now(), content(2, "b"))
	require.NoError(t, err)
	w.clock.Add(24 * time.Hour)
	young, err := k.Write(ctx, Waiting, two, w.clock.Now(), content(1, "c"))
	require.NoError(t, err)
	week := 7 * 24 * time.Hour

	w.clock.Add(6*24*time.Hour - time.Second)
	n, err := k.RemoveOld(ctx, w.clock.Now().Add(-week))
	require.NoError(t, err)
	require.Zero(t, n)
	w.clock.Add(2 * time.Second)
	w.objects.page = 1
	n, err = k.RemoveOld(ctx, w.clock.Now().Add(-week))
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.NotContains(t, w.objects.objects, old.Object)
	require.Contains(t, w.objects.objects, young.Object)
	w.clock.Add(100 * 24 * time.Hour)
	n, err = k.RemoveOld(ctx, w.clock.Now().Add(-week))
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Contains(t, w.objects.objects, held.Object)
	require.Contains(t, w.objects.objects, held.Key)
	require.Len(t, w.objects.objects, 3, "the held segment and the keys of the two streams")
}

func TestRemoveStream(t *testing.T) {
	w := timed()
	k := w.store()
	ctx := t.Context()
	var mine []string
	for first := int64(1); first <= 3; first++ {
		wrote, err := k.Write(ctx, Waiting, one, start, content(first, "a"))
		require.NoError(t, err)
		mine = append(mine, wrote.Object)
	}
	other, err := k.Write(ctx, Waiting, two, start, content(1, "a"))
	require.NoError(t, err)
	held, err := k.Write(ctx, Held, one, start, content(1, "a"))
	require.NoError(t, err)
	w.objects.page = 2
	require.NoError(t, k.RemoveStream(ctx, one))
	for _, object := range mine {
		require.NotContains(t, w.objects.objects, object)
	}
	require.Contains(t, w.objects.objects, other.Object)
	require.Contains(t, w.objects.objects, held.Object)
	require.ErrorIs(t, k.RemoveStream(ctx, Stream{Owner: one.Owner, Device: one.Device, ID: "../x"}), ErrRefused)
}

func TestBeyond_ASegmentAboveAPlace(t *testing.T) {
	w := timed()
	k := w.store()
	ctx := t.Context()
	is := func(s Stream, seq int64) bool {
		t.Helper()
		beyond, err := k.Beyond(ctx, s, seq)
		require.NoError(t, err)
		return beyond
	}
	require.False(t, is(one, 0))

	_, err := k.Write(ctx, Held, one, start, content(1, "a", "b"))
	require.NoError(t, err)
	_, err = k.Write(ctx, Held, one, start, content(3, "c", "d", "e"))
	require.NoError(t, err)
	// Neither a waiting segment, nor one of another stream, nor the key of the stream is a held segment above the place.
	_, err = k.Write(ctx, Waiting, one, start, content(6, "f"))
	require.NoError(t, err)
	_, err = k.Write(ctx, Held, two, start, content(9, "g"))
	require.NoError(t, err)

	for seq, want := range map[int64]bool{0: true, 1: true, 2: true, 3: false, 4: false, 5: false, 6: false, 1 << 40: false} {
		require.Equal(t, want, is(one, seq), seq)
	}
	require.True(t, is(two, 8))
	require.False(t, is(two, 9))

	_, err = k.Beyond(ctx, Stream{Device: "../other", ID: one.ID}, 1)
	require.ErrorIs(t, err, ErrRefused)
	_, err = k.Beyond(ctx, one, -1)
	require.ErrorIs(t, err, ErrRefused)
	w.objects.down = true
	_, err = k.Beyond(ctx, one, 1)
	require.ErrorIs(t, err, ErrUnavailable)
}
