//go:build integration

package app

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/export"
	ingestion "github.com/iRavenIO/vor/internal/ingest"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/persons"
	"github.com/iRavenIO/vor/internal/store"
)

// Over the real stores: an auditor asks for the evidence of a period. Each line of it is an entry of a block in the
// package, the opening hashes to what the blocks say, and a deleted stream shows its tombstone and no content.
func TestEvidence_APeriodOfTheRealLedger(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	owner, _, admin := s.tokens(t)
	boss := s.issuer.Token(t, map[string]any{"role": "owner"})
	d := c.device(t, owner, admin, deviceOne, 1)
	x := c.index(t)
	r := c.reading(t, x)
	r.reads.Sessions = c.stack.Cache()
	ctx := t.Context()

	rows := &store.Exports{DB: c.db, Tenant: c.stack.Tenant, Clock: clock.System{}}
	commands := &noted{queue: c.stack.Queue()}
	var work []func()
	r.reads.Exports = &export.Service{Runs: r.reads, Index: x.rows, Chain: c.reader, Files: c.objects, Sealed: c.objects, Rows: rows, Commands: commands,
		Clock: clock.System{}, Tenant: c.stack.Tenant, Origin: s.issuer.Base, KeepHours: func() int64 { return 24 }, SilentDays: func() int64 { return 14 },
		Openings: persons.New(persons.Options{Objects: c.objects, Sealer: c.inside(t).sealer, Tenant: c.stack.Tenant}),
		Start:    func(one func()) { work = append(work, one) }}
	exporter := &ingestion.Exporter{Exports: rows, People: c.people, Ledger: c.ledger, Blocks: c.reader, Events: c.stack.Queue()}

	act := func(path, token string, body map[string]any) map[string]any {
		t.Helper()
		status, answer := c.call(t, "POST", "/vor/v1/acts/"+path, token, body)
		require.Contains(t, []int{200, 201, 202}, status, answer)
		return answer
	}
	sent := func() string {
		t.Helper()
		run := d.NewRun(t)
		d.Add(t, run, 3)
		status, answer, _ := c.post(t, owner, d.Batch(t, run, 1, d.Seal(t, run)))
		require.Equal(t, 200, status, answer)
		return run
	}
	gone, kept := sent(), sent()
	status, answer, _ := c.post(t, owner, d.InstallBatch(t, 1, 0))
	require.Equal(t, 200, status, answer)
	require.NoError(t, c.registry.Keep(ctx))
	require.NoError(t, x.indexer.Sweep(ctx))
	status, answer = r.call(t, "GET", "/vor/v1/senders", admin, nil)
	require.Equal(t, 200, status, answer)
	id := answer["senders"].([]any)[0].(map[string]any)["id"].(string)
	act("holds", admin, map[string]any{"scope": "stream", "sender": id, "stream": kept, "reason": "a case"})

	from := time.Now().UTC()
	act("senders/"+id+"/streams/"+gone+"/delete", boss, map[string]any{"reason": "asked for"})
	act("reviews", admin, map[string]any{"from": from.Add(-time.Hour), "to": from, "result": "clean", "text": "seen"})
	require.NoError(t, x.indexer.Sweep(ctx))
	to := time.Now().UTC()

	auditor := s.issuer.Token(t, map[string]any{"role": "auditor", "sub": ids.New("usr"), "sid": ids.New("ses"), "rights": []string{"vor.content.read", "vor.identity.read"}})
	status, answer = r.call(t, "POST", "/vor/v1/evidence", auditor, map[string]any{"from": from, "to": to, "identities": true,
		"samples": []any{map[string]any{"sender": id, "stream": gone}, map[string]any{"sender": id, "stream": kept}}})
	require.Equal(t, 202, status, answer)
	at := "/vor/v1/evidence/" + answer["id"].(string)
	for _, one := range work {
		one()
	}
	status, answer = r.call(t, "GET", at, auditor, nil)
	require.Equal(t, [2]any{409, "export_not_ready"}, [2]any{status, answer["code"]})
	require.NoError(t, exporter.Note(ctx, commands.sent[len(commands.sent)-1]))
	status, answer = r.call(t, "GET", at, auditor, nil)
	require.Equal(t, 200, status, answer)
	files := answer["files"].([]any)
	manifest := fetched(t, files[0].(map[string]any))
	require.Equal(t, files[0].(map[string]any)["sha384"], func() string {
		all := s.exportsOf(t)
		hash, _ := all[len(all)-1].Value.Get("file_sha384").Text()
		return hash
	}(), "the ledger names the manifest: %s", manifest)

	out := map[string][]byte{}
	for in := tar.NewReader(bytes.NewReader(fetched(t, files[1].(map[string]any)))); ; {
		h, err := in.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		out[h.Name], err = io.ReadAll(in)
		require.NoError(t, err)
	}
	lines := func(name string) (all []map[string]any) {
		t.Helper()
		for line := range bytes.Lines(out[name]) {
			var one map[string]any
			require.NoError(t, json.Unmarshal(line, &one))
			all = append(all, one)
		}
		return all
	}
	// Each line names an entry by the hash that it has in a block of the package.
	entries := 0
	for name := range out {
		if !strings.HasSuffix(name, ".jsonl") || strings.Contains(name, "/") || name == "who.jsonl" {
			continue
		}
		for _, line := range lines(name) {
			if line["computed"] == true {
				continue
			}
			b, err := c.reader.Block(ctx, int64(line["block"].(float64)))
			require.NoError(t, err)
			require.Contains(t, out, ledger.Key(b.N), name)
			found := false
			for _, e := range b.Entries {
				found = found || e.Hash.String() == line["entry_hash"]
			}
			require.True(t, found, "%s: %v", name, line)
			entries++
		}
	}
	require.Equal(t, 2, entries, "the deletion and the review")

	stood := lines("opening.jsonl")
	held := 0
	for _, line := range stood {
		if line["of"] == "hold" {
			held++
			require.Equal(t, kept, line["is"].(map[string]any)["stream"])
		}
	}
	require.Equal(t, 1, held)
	require.NotNil(t, stood[0]["state"])
	require.Equal(t, gone, lines("deletions.jsonl")[0]["stream"])
	require.Equal(t, "clean", lines("reviews.jsonl")[0]["result"])
	require.NotContains(t, out, "samples/"+id+"/"+gone+".jsonl")
	require.Contains(t, string(out["samples/"+id+"/"+gone+".vor.jsonl"]), "tombstone")
	require.Contains(t, string(out["samples/"+id+"/"+kept+".jsonl"]), "example.com")

	// Everybody whom the lists name is in the file of the openings.
	known := map[any]bool{}
	for _, line := range lines("who.jsonl") {
		known[line["ref"]] = true
	}
	require.True(t, known[lines("deletions.jsonl")[0]["by"].(map[string]any)["ref"]])
}
