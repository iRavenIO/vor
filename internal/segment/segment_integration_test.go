//go:build integration

package segment

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/sealer"
	"github.com/iRavenIO/odin/pkg/testkit"
)

func TestStack_WriteReadAndDestroyTheKey(t *testing.T) {
	stack := testkit.Stack(t)
	objects := stack.Blob("vor")
	seal, err := sealer.OpenWithTokenFile(stack.Var("ODIN_KEYSERVICE_URL"), stack.KeyServiceTokenFile(), stack.Name())
	require.NoError(t, err)
	t.Cleanup(func() {
		all, err := objects.List(context.Background(), "", "")
		require.NoError(t, err)
		for _, o := range all {
			require.NoError(t, objects.Delete(context.Background(), o.Key))
		}
	})
	clock := testkit.Clock(start)
	open := func() *Store {
		return New(Options{Sealed: objects, Working: objects, Sealer: seal, Clock: clock, Tenant: stack.Tenant})
	}
	s := open()
	c := content(1, "one", "two")
	got, err := s.Write(t.Context(), Held, one, start, c)
	require.NoError(t, err)
	back, err := open().Read(t.Context(), one, got.Object, got.Key)
	require.NoError(t, err)
	require.Equal(t, c, back)

	body, err := objects.Get(t.Context(), got.Object)
	require.NoError(t, err)
	stored, err := io.ReadAll(body)
	require.NoError(t, err)
	require.NoError(t, body.Close())
	require.Equal(t, digest(stored), got.ObjectHash)

	moved := "wait" + got.Object[len("seg"):]
	_, err = objects.PutIfAbsent(t.Context(), moved, bytes.NewReader(stored), int64(len(stored)))
	require.NoError(t, err)
	_, err = s.Read(t.Context(), one, moved, got.Key)
	require.ErrorIs(t, err, ErrDamaged)

	body, err = objects.Get(t.Context(), got.Key)
	require.NoError(t, err)
	wrapped, err := io.ReadAll(body)
	require.NoError(t, err)
	require.NoError(t, body.Close())
	january := KeyName(one, start.AddDate(0, 1, 0))
	_, err = objects.PutIfAbsent(t.Context(), january, bytes.NewReader(wrapped), int64(len(wrapped)))
	require.NoError(t, err)

	require.NoError(t, objects.Delete(t.Context(), got.Key))
	clock.Add(holdFor)
	_, err = s.Read(t.Context(), one, got.Object, got.Key)
	require.ErrorIs(t, err, ErrKeyGone)
	_, err = s.Read(t.Context(), one, got.Object, january)
	require.ErrorIs(t, err, ErrDamaged)
	require.ErrorContains(t, err, "the data key was changed or moved")
}
