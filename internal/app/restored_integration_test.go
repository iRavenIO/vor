//go:build integration

package app

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"os/exec"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/stretchr/testify/require"
)

// stored gives every object of the store.
func (s *sending) stored(t *testing.T) map[string][]byte {
	t.Helper()
	blob, out := s.stack.Blob(product), map[string][]byte{}
	all, err := blob.List(t.Context(), "", "")
	require.NoError(t, err)
	for _, o := range all {
		body, err := blob.Get(t.Context(), o.Key)
		require.NoError(t, err)
		out[o.Key], err = io.ReadAll(body)
		require.NoError(t, err)
		require.NoError(t, body.Close())
	}
	return out
}

// putBack makes the store what it was.
func (s *sending) putBack(t *testing.T, was map[string][]byte) {
	t.Helper()
	blob := s.stack.Blob(product)
	all, err := blob.List(t.Context(), "", "")
	require.NoError(t, err)
	for _, o := range all {
		if _, ok := was[o.Key]; !ok {
			require.NoError(t, blob.Delete(t.Context(), o.Key))
		}
	}
	for key, body := range was {
		require.NoError(t, blob.Put(t.Context(), key, bytes.NewReader(body), int64(len(body))))
	}
}

// An older copy of the store is put back, alone or with the database. Nothing is taken until the owner accepts the loss.
// Then a new epoch begins, the tables and the index are made again, what was deleted is deleted again where the database
// still knew of it, and no sender hears of a head that is gone.
func TestRestore_TheOwnerAcceptsAnOlderCopy(t *testing.T) {
	for _, databaseToo := range []bool{false, true} {
		name := "the store alone"
		if databaseToo {
			name = "the database too"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			s := prepare(t).sending(t)
			c := s.copy(t)
			_, _, admin := s.tokens(t)
			owner := s.issuer.Token(t, map[string]any{"role": "owner"})
			d := c.device(t, owner, admin, deviceOne, 1)
			gone, kept := d.NewRun(t), d.NewRun(t)
			seals := map[string]int64{}
			for _, run := range []string{gone, kept} {
				d.Add(t, run, 3)
				seals[run] = d.Seal(t, run)
				status, answer, _ := c.post(t, owner, d.Batch(t, run, 1, seals[run]))
				require.Equal(t, 200, status, answer)
			}
			was := s.stored(t)
			top, _ := s.blocks(t)

			d.Add(t, kept, 2)
			later := d.Seal(t, kept)
			more := d.Batch(t, kept, seals[kept]+1, later)
			status, answer, _ := c.post(t, owner, more)
			require.Equal(t, 200, status, answer)
			signed := answer["receipt"].(map[string]any)["header"].(string)
			require.NoError(t, c.registry.Keep(ctx))
			id := s.read(t, "SELECT id FROM vor_sender")[0]
			act := "/vor/v1/acts/senders/" + id + "/streams/" + gone + "/delete"
			status, answer = c.call(t, "POST", act, owner, map[string]any{"reason": "the customer asked for it"})
			require.Equal(t, 200, status, answer)
			keys := "key/" + deviceOne + "/" + gone + "/"
			require.Empty(t, c.under(t, keys))
			x := c.index(t)
			require.NoError(t, x.indexer.Sweep(ctx))
			c.stop()

			s.putBack(t, was)
			known := map[string]any{"streams": []string{kept}}
			if databaseToo {
				var back []rq.Stmt
				for _, table := range []string{"vor_mark", "vor_sender", "vor_sender_key", "vor_deletion", "vor_deletion_applied", "vor_person", "vor_person_applied"} {
					back = append(back, rq.Stmt{SQL: "DELETE FROM " + table})
				}
				_, err := s.db.Exec(ctx, back...)
				require.NoError(t, err)
				place := &newestHead{cache: s.stack.Cache(), tenant: s.stack.Tenant}
				require.NoError(t, place.cache.Del(ctx, place.key()))
				known["known"] = signed
			}
			const accept = "/vor/v1/acts/ledger/restore"
			heads := "/vor/v1/ingest/senders/" + deviceOne + "/heads"
			one, two := s.copy(t), s.copy(t)
			status, answer = one.call(t, "POST", heads, owner, known)
			require.Equal(t, [2]any{503, "ledger_behind"}, [2]any{status, answer["code"]}, answer)
			status, answer, _ = two.post(t, owner, more)
			require.Equal(t, [2]any{503, "ledger_behind"}, [2]any{status, answer["code"]}, answer)
			status, answer = one.call(t, "POST", accept, admin, nil)
			require.Equal(t, [2]any{403, "forbidden"}, [2]any{status, answer["code"]})
			require.Len(t, s.stored(t), len(was), "nothing was written")

			told := s.eventsOf(t, "odin.vor.ledger.restored")
			status, answer = one.call(t, "POST", accept, owner, nil)
			require.Equal(t, 200, status, answer)
			require.Equal(t, [2]any{2.0, float64(top + 1)}, [2]any{answer["epoch"], answer["block"]})
			require.NotEmpty(t, answer["behind"])
			require.Empty(t, answer["skipped"])
			select {
			case m := <-told:
				require.Contains(t, string(m.Data), `"epoch":2`)
			case <-time.After(30 * time.Second):
				t.Fatal("no event of the restore came")
			}
			b, err := s.reader.Block(ctx, top+1)
			require.NoError(t, err)
			ref, from, ok := b.Accepted()
			require.True(t, ok)
			require.Equal(t, top+1, from)
			require.True(t, slices.ContainsFunc(b.Entries, func(e ledger.Entry) bool {
				of, _ := e.Value.Get("ref").Text()
				return e.Kind == ledger.KindPerson && of == ref
			}), "the block says who accepted it")
			require.Error(t, two.ledger.Follow(ctx))
			for _, before := range []*sendingCopy{one, two} {
				require.True(t, before.ledger.Restarted())
				before.stop()
			}

			restores := s.inside(t).restores()
			for range 2 {
				require.NoError(t, begun(ctx, restores, s.reader), "a second copy finds it done")
			}
			again, err := restores.Again(ctx)
			require.NoError(t, err)
			if databaseToo {
				require.Empty(t, again)
			} else {
				require.Len(t, again, 1)
				require.Equal(t, [3]string{gone, ref, domain.CauseRequest}, [3]string{again[0].Stream, again[0].By, again[0].Cause})
				require.NotEmpty(t, c.under(t, keys), "the older copy has the key again")
			}
			now := s.copy(t)
			r := now.reading(t, x)
			_, err = now.service.Again.Keep(ctx)
			require.NoError(t, err)
			require.True(t, now.service.Again.Ready())
			if !databaseToo {
				require.NoError(t, now.deletions.Keep(ctx))
				require.Len(t, s.tombstones(t), 1)
				require.Empty(t, c.under(t, keys))
				require.Empty(t, s.read(t, "SELECT stream FROM vor_deletion_again"))
				require.NoError(t, now.registry.Keep(ctx))
				status, answer = r.call(t, "GET", "/vor/v1/senders/"+id+"/streams/"+gone+"/records", admin, nil)
				require.Equal(t, [2]any{410, "stream_deleted"}, [2]any{status, answer["code"]})
			}

			require.Equal(t, seals[kept], now.stands(t, owner, deviceOne, kept))
			status, answer = now.call(t, "POST", heads, owner, map[string]any{"streams": []string{kept}, "known": signed})
			require.Equal(t, 200, status, "a header that was given up stops nothing: %v", answer)
			status, answer, _ = now.post(t, owner, more)
			require.Equal(t, 200, status, answer)
			require.Equal(t, later, now.stands(t, owner, deviceOne, kept))
			status, answer = now.call(t, "POST", accept, owner, nil)
			require.Equal(t, [2]any{409, "ledger_not_behind"}, [2]any{status, answer["code"]})

			index := newCurrentIndex(x.rows, restores)
			_, _, _, err = index.Newest(ctx, deviceOne, kept)
			require.ErrorIs(t, err, domain.ErrNoIndex)
			reached, err := index.Reached(ctx)
			require.NoError(t, err)
			require.Zero(t, reached, "the index of before is gone")
			_, _, found, err := index.Newest(ctx, deviceOne, kept)
			require.NoError(t, err)
			require.False(t, found)
			require.NoError(t, x.indexer.Sweep(ctx))
			reached, err = newCurrentIndex(x.rows, restores).Reached(ctx)
			require.NoError(t, err)
			require.Positive(t, reached, "it is emptied once")
		})
	}
}

// The service itself begins again when another copy accepted a restore: it makes the tables again and takes up its work.
func TestRestore_TheServiceBeginsAgain(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	_, _, admin := s.tokens(t)
	owner := s.issuer.Token(t, map[string]any{"role": "owner"})
	d := c.device(t, owner, admin, deviceOne, 1)
	run := d.NewRun(t)
	d.Add(t, run, 3)
	status, answer, _ := c.post(t, owner, d.Batch(t, run, 1, d.Seal(t, run)))
	require.Equal(t, 200, status, answer)
	c.stop()
	top, _ := s.blocks(t)
	require.NoError(t, s.stack.Blob(product).Delete(t.Context(), ledger.Key(top)))

	// A line that does not come ends the service, and the test then shows what it said.
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, s.program, ingest)
	cmd.Env = append(slices.Clone(s.env), "ODIN_HTTP_ADDR="+freeAddress(t), "ODIN_INTERNAL_ADDR="+freeAddress(t))
	pipe, err := cmd.StdoutPipe()
	require.NoError(t, err)
	var faults, log strings.Builder
	cmd.Stderr = &faults
	require.NoError(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	lines := bufio.NewScanner(pipe)
	await := func(event string) {
		for {
			require.True(t, lines.Scan(), "the service ended before %s:\n%s%s", event, log.String(), faults.String())
			log.WriteString(lines.Text() + "\n")
			if strings.Contains(lines.Text(), `"`+event+`"`) {
				return
			}
		}
	}
	await("service.ready")
	status, answer = s.copy(t).call(t, "POST", "/vor/v1/acts/ledger/restore", owner, nil)
	require.Equal(t, 200, status, answer)
	await("ledger.begins_again")
	await("ledger.tables_emptied")
	await("index.emptied")
	require.Equal(t, []string{"2"}, s.read(t, "SELECT CAST(epoch AS TEXT) FROM vor_restored"))
	require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
	for lines.Scan() {
		log.WriteString(lines.Text() + "\n")
	}
	require.NoError(t, cmd.Wait(), faults.String())
}
