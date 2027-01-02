package ingest

import (
	"encoding/base64"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/vor/internal/ledger"
)

func TestKnownOf(t *testing.T) {
	for text, want := range map[string][]byte{
		``: nil, `null`: nil, `""`: {}, `7`: {}, `{"a":1}`: {}, `"%%"`: {}, `"` + base64.StdEncoding.EncodeToString([]byte("text")) + `"`: []byte("text"),
	} {
		got := knownOf(json.RawMessage(text))
		require.Equal(t, want, got, text)
		require.Equal(t, want == nil, got == nil, text)
	}
}

// The store and the tables were put back, and the database knows nothing. What a sender shows with a batch or with the
// request for its heads stops the service, and the block put there again opens it.
func TestTake_AHeaderThatTheStoreLacks(t *testing.T) {
	w := newWaiting(t)
	ctx := t.Context()
	run, last := w.sent(2)
	w.d.Add(t, run, 2)
	next := w.d.Seal(t, run)
	got, err := w.c.Take(ctx, anna, w.sealed(w.d, run, last+1, next))
	require.NoError(t, err)
	known := got.Receipt.Header
	_, _, _, err = w.c.Heads(ctx, anna, w.device, []string{run}, known)
	require.NoError(t, err, "the store holds it")
	w.d.Add(t, run, 2)
	batch := w.sealed(w.d, run, next+1, w.d.Seal(t, run))
	w.c.stop()

	key := ledger.Key(got.Block)
	block := w.store.objects[key]
	delete(w.store.objects, key)
	w.db.mark = nil
	w.db.applied, w.db.rows = 0, nil
	c := w.copy()
	batch.Known = []byte("nobody signed this")
	_, _, _, err = c.Heads(ctx, anna, w.device, []string{run}, batch.Known)
	require.NoError(t, err)
	batch.Known = known
	_, err = c.Take(ctx, anna, batch)
	require.ErrorIs(t, err, ledger.ErrBehind)
	_, _, _, err = w.copy().Heads(ctx, anna, w.device, []string{run}, known)
	require.ErrorIs(t, err, ledger.ErrBehind)
	require.Equal(t, "ledger_behind", codeOf(fault(ctx, err)))
	require.Empty(t, w.store.objects[key], "nothing was written")
	w.store.objects[key] = block
	_, err = c.Take(ctx, anna, batch)
	require.NoError(t, err)
}
