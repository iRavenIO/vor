package segment

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
)

func TestFork_TheEvidenceIsKeptOnce(t *testing.T) {
	w := timed()
	k := w.store()
	ctx := t.Context()
	seen := record.HashOf([]byte("the other history"))

	object, err := k.WriteFork(ctx, one, start, 7, seen, content(7, "g", "h"))
	require.NoError(t, err)
	require.Equal(t, "fork/"+one.Device+"/"+one.ID+"/000000000007-"+seen.String()[len("sha384:"):len("sha384:")+16]+".seg", object)
	require.NotContains(t, string(w.objects.objects[object]), "g\n")
	got, err := k.ReadFork(ctx, one, object)
	require.NoError(t, err)
	require.Equal(t, content(7, "g", "h"), got)

	// The same fork is seen again, in the next month and with other records around it: the first object stays.
	before := string(w.objects.objects[object])
	w.clock.Add(40 * 24 * time.Hour)
	again, err := k.WriteFork(ctx, one, w.clock.Now(), 7, seen, content(7, "g"))
	require.NoError(t, err)
	require.Equal(t, object, again)
	require.Equal(t, before, string(w.objects.objects[object]))
	got, err = k.ReadFork(ctx, one, object)
	require.NoError(t, err)
	require.Len(t, got.Records, 2)

	// Another hash for the same place is another object, and another stream has its own.
	other, err := k.WriteFork(ctx, one, start, 7, record.HashOf([]byte("a third history")), content(7, "x"))
	require.NoError(t, err)
	require.NotEqual(t, object, other)
	_, err = k.ReadFork(ctx, two, object)
	require.ErrorIs(t, err, ErrDamaged)
	// It is no segment of the stream, and a segment is no evidence.
	_, err = k.Read(ctx, one, object, KeyName(one, start))
	require.ErrorIs(t, err, ErrDamaged)
	held, err := k.Write(ctx, Held, one, start, content(1, "a"))
	require.NoError(t, err)
	_, err = k.ReadFork(ctx, one, held.Object)
	require.ErrorIs(t, err, ErrDamaged)

	for _, bad := range []func() error{
		func() error { _, err := k.WriteFork(ctx, one, start, 0, seen, content(1, "a")); return err },
		func() error { _, err := k.WriteFork(ctx, one, time.Time{}, 1, seen, content(1, "a")); return err },
		func() error { _, err := k.WriteFork(ctx, one, start, 1, record.Hash{}, content(1, "a")); return err },
		func() error { _, err := k.WriteFork(ctx, one, start, 1, seen, Content{}); return err },
	} {
		require.ErrorIs(t, bad(), ErrRefused)
	}

	// An object that stands there and does not open is not taken for the evidence.
	third := record.HashOf([]byte("a fourth history"))
	w.objects.objects[ForkName(one, 9, third)] = []byte("not a segment")
	_, err = k.WriteFork(ctx, one, start, 9, third, content(9, "i"))
	require.ErrorIs(t, err, ErrDamaged)
	w.objects.down = true
	_, err = k.WriteFork(ctx, one, start, 11, seen, content(11, "k"))
	require.ErrorIs(t, err, ErrUnavailable)
}
