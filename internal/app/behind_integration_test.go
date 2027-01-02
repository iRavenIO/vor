//go:build integration

package app

import (
	"bytes"
	"io"
	"testing"

	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/stretchr/testify/require"
)

// An older copy of the object store and of the database is put back. The cache alone knows the newest block, and then a
// sender alone. Each time every copy stops and writes nothing, and goes on once the blocks are there again.
func TestBehind_AnOlderCopyIsPutBack(t *testing.T) {
	for _, teller := range []string{"the cache", "a sender"} {
		t.Run(teller, func(t *testing.T) {
			s := prepare(t).sending(t)
			c := s.copy(t)
			owner, _, admin := s.tokens(t)
			d := c.device(t, owner, admin, deviceOne, 1)
			run := d.NewRun(t)
			d.Add(t, run, 3)
			first := d.Seal(t, run)
			status, answer, _ := c.post(t, owner, d.Batch(t, run, 1, first))
			require.Equal(t, 200, status, answer)
			signed := answer["receipt"].(map[string]any)["header"].(string)
			c.stop()

			ctx, blob := t.Context(), s.stack.Blob(product)
			n := int64(answer["held"].(map[string]any)["block"].(float64))
			body, err := blob.Get(ctx, ledger.Key(n))
			require.NoError(t, err)
			block, err := io.ReadAll(body)
			require.NoError(t, err)
			require.NoError(t, body.Close())
			require.NoError(t, blob.Delete(ctx, ledger.Key(n)))
			_, err = s.db.Exec(ctx, rq.Stmt{SQL: "DELETE FROM vor_mark"}, rq.Stmt{SQL: "DELETE FROM vor_sender"}, rq.Stmt{SQL: "DELETE FROM vor_sender_key"})
			require.NoError(t, err)
			place := &newestHead{cache: s.stack.Cache(), tenant: s.stack.Tenant}
			held, there, err := place.Newest(ctx)
			require.NoError(t, err)
			require.True(t, there)
			require.Equal(t, signed, held)
			known := map[string]any{"streams": []string{run}}
			if teller == "a sender" {
				require.NoError(t, place.cache.Del(ctx, place.key()))
				known["known"] = signed
			}

			heads := "/vor/v1/ingest/senders/" + deviceOne + "/heads"
			one, two := s.copy(t), s.copy(t)
			status, answer = one.call(t, "POST", heads, owner, known)
			require.Equal(t, [2]any{503, "ledger_behind"}, [2]any{status, answer["code"]}, answer)
			for _, copied := range []*sendingCopy{one, two} {
				status, answer, _ = copied.post(t, owner, d.Batch(t, run, 1, first))
				require.Equal(t, [2]any{503, "ledger_behind"}, [2]any{status, answer["code"]}, answer)
			}
			_, err = blob.Get(ctx, ledger.Key(n))
			require.Error(t, err, "nothing was written")
			require.Len(t, s.read(t, "SELECT hash FROM vor_later_head"), 1)

			require.NoError(t, blob.Put(ctx, ledger.Key(n), bytes.NewReader(block), int64(len(block))))
			require.Equal(t, first, two.stands(t, owner, deviceOne, run))
		})
	}
}
