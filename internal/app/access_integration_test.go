//go:build integration

package app

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/clock"
	ingestion "github.com/iRavenIO/vor/internal/ingest"
	"github.com/iRavenIO/vor/internal/ledger"
)

// Over the real queue: a read of content is in the ledger before it is answered, the list names it, and with nobody who
// writes the ledger nothing is handed out.
func TestAccess_NoContentWithoutAnEntry(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	owner, _, admin := s.tokens(t)
	d := c.device(t, owner, admin, deviceOne, 1)
	run := d.NewRun(t)
	d.Add(t, run, 3)
	last := d.Seal(t, run)
	status, answer, _ := c.post(t, owner, d.Batch(t, run, 1, last))
	require.Equal(t, 200, status, answer)
	status, answer, _ = c.post(t, owner, d.InstallBatch(t, 1, 0))
	require.Equal(t, 200, status, answer)
	require.NoError(t, c.registry.Keep(t.Context()))
	x := c.index(t)
	require.NoError(t, x.indexer.Sweep(t.Context()))
	r := c.reading(t, x)
	r.reads.Commands = c.stack.Queue()

	p := c.inside(t)
	p.queue = c.stack.Queue()
	reads := &ingestion.Reads{People: c.people, Ledger: c.ledger, Blocks: c.reader, Clock: clock.System{}}
	ctx, stop := context.WithCancel(t.Context())
	var running sync.WaitGroup
	t.Cleanup(func() { stop(); running.Wait() })
	running.Go(func() { p.consumeNotes(ctx, nil, reads.Begin, nil) })

	accesses := func() (out []ledger.Entry) {
		require.NoError(t, c.reader.Blocks(t.Context(), 0, func(b *ledger.Block) error {
			for _, e := range b.Entries {
				if e.Kind == ledger.KindAccess {
					out = append(out, e)
				}
			}
			return nil
		}))
		return out
	}
	status, answer = r.call(t, "GET", "/vor/v1/senders", admin, nil)
	require.Equal(t, 200, status, answer)
	id := answer["senders"].([]any)[0].(map[string]any)["id"].(string)
	stream := "/vor/v1/senders/" + id + "/streams/" + run
	status, answer = r.call(t, "GET", stream+"/records", admin, nil)
	require.Equal(t, 200, status, answer)
	require.Empty(t, accesses(), "a list without content")
	status, answer = r.call(t, "GET", stream+"/records?content=true&from_seq=2&limit=2", admin, nil)
	require.Equal(t, 200, status, answer)
	require.Len(t, answer["records"], 2)
	require.Len(t, accesses(), 1)
	status, answer = r.call(t, "POST", stream+"/verify", admin, nil)
	require.Equal(t, 200, status, answer)
	require.Len(t, accesses(), 2)

	// The list names who read which records, and a read changes nothing of what the index says of the stream.
	block, _, _, err := x.rows.Newest(t.Context(), deviceOne, run)
	require.NoError(t, err)
	require.NoError(t, x.indexer.Sweep(t.Context()))
	after, _, found, err := x.rows.Newest(t.Context(), deviceOne, run)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, block, after)
	list := func(query string) []any {
		status, answer := r.call(t, "GET", "/vor/v1/access"+query, admin, nil)
		require.Equal(t, 200, status, answer)
		return answer["accesses"].([]any)
	}
	all := list("")
	require.Len(t, all, 2)
	first := all[0].(map[string]any)
	require.Equal(t, []any{"content", id, run, 2.0, 3.0, "member"},
		[]any{first["what"], first["sender"], first["stream"], first["from"], first["to"], first["as"]})
	require.Equal(t, "verify", all[1].(map[string]any)["what"])
	require.Equal(t, all, list("?sender="+id+"&stream="+run+"&by="+first["by"].(string)+"&from=2020-01-01T00:00:00Z"))
	require.Empty(t, list("?stream=install"))
	require.Empty(t, list("?to=2020-01-01T00:00:00Z"))
	require.Empty(t, list("?by=vp_00000000000000000000000000"))
	status, answer = r.call(t, "GET", "/vor/v1/access?limit=1", admin, nil)
	require.Equal(t, 200, status, answer)
	require.Equal(t, all[1:], list("?cursor="+answer["next_cursor"].(string)))

	// Nobody writes the ledger any more.
	stop()
	running.Wait()
	status, answer = r.call(t, "GET", stream+"/records?content=true", admin, nil)
	require.Equal(t, [2]any{503, "trace_unavailable"}, [2]any{status, answer["code"]})
	require.NotContains(t, answer, "records")
	require.Len(t, accesses(), 2)
}
