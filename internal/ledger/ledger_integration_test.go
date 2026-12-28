//go:build integration

package ledger

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/testkit"
)

// onStack is a world whose blocks are in the object store of the development stack, under a tenant of its own.
func onStack(t *testing.T) (*blob.Store, func() *Ledger, Reader) {
	t.Helper()
	w, objects := newWorld(t), testkit.Stack(t).Blob("vor")
	t.Cleanup(func() {
		for {
			page, err := objects.List(context.Background(), "", "")
			require.NoError(t, err)
			if len(page) == 0 {
				return
			}
			for _, o := range page {
				require.NoError(t, objects.Delete(context.Background(), o.Key))
			}
		}
	})
	o := w.options()
	o.Objects = objects
	o.Gather = func() time.Duration { return 20 * time.Millisecond } // for fewer blocks; the result does not hang on it
	return objects, func() *Ledger { return New(o) }, o.Reader
}

func TestStack_TwoCopiesWriteBlocksAtOnce(t *testing.T) {
	_, ledger, r := onStack(t)
	twoWriters(t, run(t, ledger()), run(t, ledger()), r, 10_000)
}

func TestStack_RemoveTheNewestThreeBlocks(t *testing.T) {
	objects, ledger, _ := onStack(t)
	l := run(t, ledger())
	for _, id := range []string{"a", "b", "c", "d"} {
		_, err := l.Append(t.Context(), note(id))
		require.NoError(t, err)
	}
	for n := int64(3); n <= 5; n++ {
		require.NoError(t, objects.Delete(t.Context(), Key(n)))
	}
	_, err := l.Append(t.Context(), note("e"))
	require.ErrorIs(t, err, ErrBehind)
	left, err := objects.List(t.Context(), folder, "")
	require.NoError(t, err)
	require.Len(t, left, 2)
}

func TestStack_AnObjectThatIsNoBlock(t *testing.T) {
	objects, ledger, _ := onStack(t)
	first, second := run(t, ledger()), run(t, ledger())
	_, err := first.Append(t.Context(), note("a"))
	require.NoError(t, err)
	const text = "this is no block\n"
	wrote, err := objects.PutIfAbsent(t.Context(), Key(3), strings.NewReader(text), int64(len(text)))
	require.NoError(t, err)
	require.True(t, wrote)
	for _, l := range []*Ledger{first, second} {
		_, err := l.Append(t.Context(), note("b"))
		require.ErrorIs(t, err, ErrBehind)
	}
	left, err := objects.List(t.Context(), folder, "")
	require.NoError(t, err)
	require.Len(t, left, 3)
	body, err := objects.Get(t.Context(), Key(3))
	require.NoError(t, err)
	defer func() { _ = body.Close() }()
	b, err := io.ReadAll(body)
	require.NoError(t, err)
	require.Equal(t, text, string(b))
}
