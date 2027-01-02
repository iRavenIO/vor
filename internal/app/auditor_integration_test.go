//go:build integration

package app

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	ingestion "github.com/iRavenIO/vor/internal/ingest"
	"github.com/iRavenIO/vor/internal/ledger"
)

// Over the real queue, cache and ledger: an auditor reads, each session and each read of content has its entry, and no
// act but a review is open.
func TestAuditor_ReadsAndLeavesATrace(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	owner, _, admin := s.tokens(t)
	d := c.device(t, owner, admin, deviceOne, 1)
	run := d.NewRun(t)
	d.Add(t, run, 3)
	status, answer, _ := c.post(t, owner, d.Batch(t, run, 1, d.Seal(t, run)))
	require.Equal(t, 200, status, answer)
	require.NoError(t, c.registry.Keep(t.Context()))
	x := c.index(t)
	require.NoError(t, x.indexer.Sweep(t.Context()))
	r := c.reading(t, x)
	r.reads.Commands, r.reads.Sessions = c.stack.Queue(), c.stack.Cache()

	p := c.inside(t)
	p.queue = c.stack.Queue()
	reads := &ingestion.Reads{People: c.people, Ledger: c.ledger, Blocks: c.reader, Clock: clock.System{}}
	ctx, stop := context.WithCancel(t.Context())
	var running sync.WaitGroup
	t.Cleanup(func() { stop(); running.Wait() })
	running.Go(func() { p.consumeNotes(ctx, nil, reads.Begin, nil) })

	entries := func() (out [][2]string) {
		require.NoError(t, c.reader.Blocks(t.Context(), 0, func(b *ledger.Block) error {
			for _, e := range b.Entries {
				if e.Kind == ledger.KindAccess {
					what, _ := e.Value.Get("what").Text()
					as, _ := e.Value.Get("as").Text()
					out = append(out, [2]string{what, as})
				}
			}
			return nil
		}))
		return out
	}
	user := ids.New("usr")
	token := func(rights ...string) string {
		return s.issuer.Token(t, map[string]any{"role": "auditor", "sub": user, "sid": ids.New("ses"), "rights": rights})
	}
	auditor := token()
	status, answer = r.call(t, "GET", "/vor/v1/senders", auditor, nil)
	require.Equal(t, 200, status, answer)
	require.Equal(t, [][2]string{{"session", "auditor"}}, entries())
	id := answer["senders"].([]any)[0].(map[string]any)["id"].(string)
	status, answer = r.call(t, "GET", "/vor/v1/ledger/blocks", auditor, nil)
	require.Equal(t, 200, status, answer)
	require.Len(t, entries(), 1, "one session, one entry")

	content := "/vor/v1/senders/" + id + "/streams/" + run + "/records?content=true"
	status, answer = r.call(t, "GET", content, auditor, nil)
	require.Equal(t, 403, status, answer)
	require.Len(t, entries(), 1)
	status, answer = r.call(t, "GET", content, token("vor.content.read"), nil)
	require.Equal(t, 200, status, answer)
	require.NotEmpty(t, answer["records"].([]any)[0].(map[string]any)["bytes"])
	require.Equal(t, [][2]string{{"session", "auditor"}, {"session", "auditor"}, {"content", "auditor"}}, entries())
	status, answer = r.call(t, "GET", content, admin, nil)
	require.Equal(t, 200, status, answer)
	require.Equal(t, [2]string{"content", "member"}, entries()[3])

	// The list shows a session without a sender.
	require.NoError(t, x.indexer.Sweep(t.Context()))
	status, answer = r.call(t, "GET", "/vor/v1/access", auditor, nil)
	require.Equal(t, 200, status, answer)
	first := answer["accesses"].([]any)[0].(map[string]any)
	require.Equal(t, [2]any{"session", "auditor"}, [2]any{first["what"], first["as"]})
	require.NotContains(t, first, "sender")

	// Each operation that writes, from the list of all of them.
	file, err := os.ReadFile("../../testdata/operation_names.txt")
	require.NoError(t, err)
	refused := 0
	for line := range strings.Lines(string(file)) {
		f := strings.Fields(line)
		method, path, name := f[0], f[1], f[2]
		if !strings.Contains(path, "/acts/") && !strings.Contains(path, "/ingest/") && name != "createExport" {
			continue
		}
		at := c
		if name == "createExport" {
			at = r
		}
		status, answer := at.call(t, method, path, auditor, map[string]any{})
		if name == "createReview" {
			require.Equal(t, 400, status, "the empty review is refused, the auditor is not: %v", answer)
			continue
		}
		require.Equal(t, 403, status, "%s %s: %v", method, path, answer)
		refused++
	}
	require.Greater(t, refused, 15)
}
