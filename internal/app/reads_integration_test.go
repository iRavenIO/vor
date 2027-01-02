//go:build integration

package app

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/vor/internal/domain"
	ingestion "github.com/iRavenIO/vor/internal/ingest"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/note"
	querying "github.com/iRavenIO/vor/internal/query"
	"github.com/iRavenIO/vor/internal/segment"
	"github.com/iRavenIO/vor/internal/store"
)

// noting gives the command of a read to the program that writes the ledger, with no queue between.
type noting struct{ reads *ingestion.Reads }

func (n noting) PublishAs(ctx context.Context, _, _ string, _ queue.Actor, data any) error {
	return n.reads.Note(ctx, data.(domain.AccessNote))
}

// reading gives a copy whose calls go to the read routes, over the stores of the stack and the index of the test.
func (c *sendingCopy) reading(t *testing.T, x *indexed) *sendingCopy {
	t.Helper()
	p := c.inside(t)
	service := &querying.Service{
		Senders:   &store.Senders{DB: c.db, Tenant: c.stack.Tenant, Clock: clock.System{}},
		Index:     x.rows,
		Segments:  segment.New(segment.Options{Sealed: c.objects, Working: c.objects, Sealer: p.sealer, Clock: clock.System{}, Tenant: c.stack.Tenant}),
		Chain:     c.reader,
		Marks:     &store.Marks{DB: c.db, Tenant: c.stack.Tenant, Clock: clock.System{}},
		Deletions: store.Withheld{Deletions: &store.Deletions{DB: c.db, Tenant: c.stack.Tenant, Clock: clock.System{}}, Restores: p.restores()},
		Notes:     &store.Notes{DB: c.db, Tenant: c.stack.Tenant, Clock: clock.System{}},
		Texts:     &note.Reader{Objects: c.objects, Opener: p.sealer, Tenant: c.stack.Tenant},
		Holds:     &store.Rules{DB: c.db, Tenant: c.stack.Tenant, Clock: clock.System{}},
		Classes:   &store.Rules{DB: c.db, Tenant: c.stack.Tenant, Clock: clock.System{}},
		Reviews:   &store.Reviews{DB: c.db, Tenant: c.stack.Tenant, Clock: clock.System{}},
		Accesses:  x.rows,
		Erased:    &store.Persons{DB: c.db, Tenant: c.stack.Tenant, Clock: clock.System{}},
		CopyDays:  func() int64 { return 35 },
		Commands:  noting{&ingestion.Reads{People: c.people, Ledger: c.ledger, Blocks: c.reader, Clock: clock.System{}}},
		Clock:     clock.System{},
	}
	rt := authz.NewRouter(authz.Deps{Limits: httpx.Limits{Product: product, Cache: c.stack.Cache(), Clock: clock.System{}, Proxies: 1},
		BaseURL: c.issuer.Base, InstallState: func(context.Context) (string, error) { return "installed", nil }, Verifier: c.issuer.Verifier()})
	querying.Register(rt, func() *querying.Service { return service })
	server := httptest.NewServer(rt.Public())
	t.Cleanup(server.Close)
	reads := *c
	reads.url, reads.reads = server.URL, service
	return &reads
}

// What a device sent is read back through the routes: the sender from the tables, the streams and the records from the
// index, what the records say from the segments, and the blocks from the object store.
func TestReads_WhatADeviceSent(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	owner, _, admin := s.tokens(t)
	d := c.device(t, owner, admin, deviceOne, 1)
	x := c.index(t)
	r := c.reading(t, x)
	reader := s.issuer.Token(t, map[string]any{"role": "reader"})
	ctx := t.Context()

	run := d.NewRun(t)
	d.Add(t, run, 3)
	require.EqualValues(t, 5, d.Seal(t, run))
	d.Add(t, run, 2)
	require.EqualValues(t, 8, d.Seal(t, run))
	for _, stretch := range [][2]int64{{1, 5}, {6, 8}} {
		status, answer, _ := c.post(t, owner, d.Batch(t, run, stretch[0], stretch[1]))
		require.Equal(t, 200, status, answer)
	}
	entries, _ := d.Entries(t, 1, 0)
	status, answer, _ := c.post(t, owner, d.InstallBatch(t, 1, 0))
	require.Equal(t, 200, status, answer)
	require.NoError(t, c.registry.Keep(ctx))
	require.NoError(t, x.indexer.Sweep(ctx))
	lines, _ := d.Lines(t, run, 1, 8)

	// The senders.
	status, answer = r.call(t, "GET", "/vor/v1/senders?state=active", reader, nil)
	require.Equal(t, 200, status, answer)
	require.Len(t, answer["senders"], 1)
	is := answer["senders"].([]any)[0].(map[string]any)
	id := is["id"].(string)
	require.Equal(t, [4]any{deviceOne, "active", "l", "device"}, [4]any{is["device_id"], is["state"], is["label"], is["sort"]})
	require.Len(t, is["key_ids"], 2)
	require.True(t, ids.Valid(is["owner"].(string), "vp"), "the owner is a reference, never a user")
	status, answer = r.call(t, "GET", "/vor/v1/senders?owner="+is["owner"].(string)+"&state=pending", reader, nil)
	require.Equal(t, 200, status, answer)
	require.Empty(t, answer["senders"])
	status, answer = r.call(t, "GET", "/vor/v1/senders/"+id, reader, nil)
	require.Equal(t, 200, status, answer)
	require.Len(t, answer["keys"], 2)
	require.EqualValues(t, 2, answer["streams"])
	require.EqualValues(t, 8+len(entries), answer["records"])
	require.NotEmpty(t, answer["last_receipt_at"])
	status, answer = r.call(t, "GET", "/vor/v1/senders/snd_"+ids.New("snd")[4:], reader, nil)
	require.Equal(t, [2]any{404, "sender_not_found"}, [2]any{status, answer["code"]})

	// The streams.
	status, answer = r.call(t, "GET", "/vor/v1/streams?sender="+id, reader, nil)
	require.Equal(t, 200, status, answer)
	streams := answer["streams"].([]any)
	require.Len(t, streams, 2)
	require.Equal(t, [3]any{id, record.StreamInstall, float64(len(entries))},
		[3]any{streams[0].(map[string]any)["sender"], streams[0].(map[string]any)["stream"], streams[0].(map[string]any)["seq"]})
	require.Equal(t, [3]any{run, 8.0, "open"}, [3]any{streams[1].(map[string]any)["stream"], streams[1].(map[string]any)["records"], streams[1].(map[string]any)["state"]})
	status, answer = r.call(t, "GET", "/vor/v1/streams?limit=1", reader, nil)
	require.Equal(t, 200, status, answer)
	status, answer = r.call(t, "GET", "/vor/v1/streams?limit=1&cursor="+answer["next_cursor"].(string), reader, nil)
	require.Equal(t, 200, status, answer)
	require.Equal(t, run, answer["streams"].([]any)[0].(map[string]any)["stream"])
	status, answer = r.call(t, "GET", "/vor/v1/streams?from=2001-01-01T00:00:00Z&to=2002-01-01T00:00:00Z&state=open", reader, nil)
	require.Equal(t, 200, status, answer)
	for _, one := range answer["streams"].([]any) {
		require.NotEqual(t, run, one.(map[string]any)["stream"], "no record of the run says a time in that year")
	}
	stream := "/vor/v1/senders/" + id + "/streams/" + run
	status, answer = r.call(t, "GET", stream, reader, nil)
	require.Equal(t, 200, status, answer)
	head := answer["head"].(map[string]any)
	require.Equal(t, [2]any{8.0, record.HashOf(lines[7]).String()}, [2]any{head["seq"], head["hash"]})
	require.Equal(t, [2]any{2.0, 8.0}, [2]any{answer["seals"].(map[string]any)["held"], answer["seals"].(map[string]any)["newest_seq"]})
	require.EqualValues(t, 8, answer["records"])
	require.NotEmpty(t, answer["first_ts"])
	status, answer = r.call(t, "GET", "/vor/v1/senders/"+id+"/streams/run_01JABCDEFGHJKMNPQRSTVWXYZ0", reader, nil)
	require.Equal(t, [2]any{404, "stream_not_found"}, [2]any{status, answer["code"]})

	// The records, without what they say.
	status, answer = r.call(t, "GET", stream+"/records", reader, nil)
	require.Equal(t, 200, status, answer)
	records := answer["records"].([]any)
	require.Len(t, records, 8)
	for i, one := range records {
		hash := record.HashOf(lines[i])
		is := one.(map[string]any)
		require.Equal(t, [2]any{float64(i + 1), hex.EncodeToString(hash[:16])}, [2]any{is["seq"], is["hash16"]})
		require.NotContains(t, is, "bytes")
		require.NotEmpty(t, is["received_at"])
	}
	require.Equal(t, "net", records[2].(map[string]any)["kind"])
	status, answer = r.call(t, "GET", stream+"/records?kind=net&from_seq=3&limit=2", reader, nil)
	require.Equal(t, 200, status, answer)
	require.Len(t, answer["records"], 2)
	require.NotEmpty(t, answer["next_from_seq"])

	// What they say is its own permission. With it: byte for byte what the sender sent.
	status, answer = r.call(t, "GET", stream+"/records?content=true", reader, nil)
	require.Equal(t, [2]any{403, "forbidden"}, [2]any{status, answer["code"]})
	status, answer = r.call(t, "GET", stream+"/records?content=true", admin, nil)
	require.Equal(t, 200, status, answer)
	for i, one := range answer["records"].([]any) {
		got, err := base64.StdEncoding.DecodeString(one.(map[string]any)["bytes"].(string))
		require.NoError(t, err)
		require.Equal(t, lines[i], got)
		require.Equal(t, record.HashOf(lines[i]).String(), one.(map[string]any)["hash"])
	}
	status, answer = r.call(t, "GET", "/vor/v1/senders/"+id+"/streams/install/records?content=true", admin, nil)
	require.Equal(t, 200, status, answer)
	require.Len(t, answer["records"], len(entries))
	for i, one := range answer["records"].([]any) {
		got, err := base64.StdEncoding.DecodeString(one.(map[string]any)["bytes"].(string))
		require.NoError(t, err)
		require.Equal(t, entries[i].Body, got)
		require.Equal(t, entries[i].Kind, one.(map[string]any)["kind"])
	}

	// The ledger. Two of the reads above have their entry in it.
	top, _ := s.blocks(t)
	newest, err := s.reader.Block(ctx, top)
	require.NoError(t, err)
	status, answer = r.call(t, "GET", "/vor/v1/ledger/head", reader, nil)
	require.Equal(t, 200, status, answer)
	require.Equal(t, [3]any{float64(top), newest.Hash.String(), base64.StdEncoding.EncodeToString(newest.Signed)},
		[3]any{answer["n"], answer["hash"], answer["header"]})
	require.Len(t, answer["entry_hashes"], len(newest.Entries))
	status, answer = r.call(t, "GET", "/vor/v1/ledger/blocks?entries=true", reader, nil)
	require.Equal(t, 200, status, answer)
	blocks := answer["blocks"].([]any)
	require.Len(t, blocks, int(top))
	segments := 0
	for n, one := range blocks {
		b, err := s.reader.Block(ctx, int64(n)+1)
		require.NoError(t, err)
		lines := one.(map[string]any)["entries"].([]any)
		require.Len(t, lines, len(b.Entries))
		for i, e := range b.Entries {
			require.Equal(t, string(e.Line), lines[i])
			if e.Kind == ledger.KindSegment {
				segments++
			}
		}
	}
	require.Equal(t, 3, segments)
	status, answer = r.call(t, "GET", "/vor/v1/ledger/blocks?from=2&limit=1", reader, nil)
	require.Equal(t, 200, status, answer)
	require.Len(t, answer["blocks"], 1)
	require.NotContains(t, answer["blocks"].([]any)[0], "entries")
	require.EqualValues(t, 3, answer["next_from"])

	// A caller without the permissions sees nothing of it.
	for _, path := range []string{"/vor/v1/senders", "/vor/v1/senders/" + id, "/vor/v1/streams", stream, stream + "/records", "/vor/v1/ledger/head",
		"/vor/v1/ledger/blocks"} {
		status, answer = r.call(t, "GET", path, owner, nil)
		require.Equal(t, [2]any{403, "forbidden"}, [2]any{status, answer["code"]}, path)
	}

	// The trace store is away: the lists say so, and the sender and the ledger still answer.
	x.away.Store(true)
	for _, path := range []string{"/vor/v1/streams", stream, stream + "/records", stream + "/records?content=true"} {
		status, answer = r.call(t, "GET", path, admin, nil)
		require.Equal(t, [2]any{503, "store_unavailable"}, [2]any{status, answer["code"]}, path)
	}
	status, answer = r.call(t, "GET", "/vor/v1/senders/"+id, reader, nil)
	require.Equal(t, 200, status, answer)
	require.NotContains(t, answer, "records")
	status, answer = r.call(t, "GET", "/vor/v1/senders", reader, nil)
	require.Equal(t, 200, status, answer)
	status, answer = r.call(t, "GET", "/vor/v1/ledger/head", reader, nil)
	require.Equal(t, [2]any{200, float64(top)}, [2]any{status, answer["n"]})
	status, answer = r.call(t, "GET", "/vor/v1/ledger/blocks?limit=1", reader, nil)
	require.Equal(t, 200, status, answer)
}
