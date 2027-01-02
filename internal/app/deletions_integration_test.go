//go:build integration

package app

import (
	"bytes"
	"encoding/base64"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/vor/internal/export"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/note"
	"github.com/iRavenIO/vor/internal/store"
	checks "github.com/iRavenIO/vor/internal/verify"
	"github.com/stretchr/testify/require"
)

// tombstones gives the entries tombstone of the ledger.
func (s *sending) tombstones(t *testing.T) (out []ledger.Entry) {
	t.Helper()
	require.NoError(t, s.reader.Blocks(t.Context(), 0, func(b *ledger.Block) error {
		for _, e := range b.Entries {
			if e.Kind == ledger.KindTombstone {
				out = append(out, e)
			}
		}
		return nil
	}))
	return out
}

// The owner deletes a run: the ledger has a tombstone, the data keys are gone from the store, the segments stay, and
// nothing of the run is given out or taken any more. The chain still holds, and the index built again is the same.
func TestDeletion_ARunEndsAndItsKeysAreDestroyed(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	enrols, _, admin := s.tokens(t)
	owner := s.issuer.Token(t, map[string]any{"role": "owner"})
	d := c.device(t, enrols, admin, deviceOne, 1)
	x := c.index(t)
	r := c.reading(t, x)
	r.reads.Exports = &export.Service{Runs: r.reads, Index: x.rows, Chain: c.reader, Files: c.objects, Sealed: c.objects,
		Rows: &store.Exports{DB: c.db, Tenant: c.stack.Tenant, Clock: clock.System{}}, Commands: &noted{queue: c.stack.Queue()},
		Clock: clock.System{}, Tenant: c.stack.Tenant, Origin: s.issuer.Base, KeepHours: func() int64 { return 24 }}
	ctx := t.Context()
	told := s.eventsOf(t, "odin.vor.stream.>")
	text := func(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }

	send := func(n int) (string, int64) {
		t.Helper()
		run := d.NewRun(t)
		d.Add(t, run, n)
		last := d.Seal(t, run)
		status, answer, _ := c.post(t, enrols, d.Batch(t, run, 1, last))
		require.Equal(t, 200, status, answer)
		return run, last
	}
	run, last := send(3)
	other, _ := send(2)
	require.NoError(t, c.registry.Keep(ctx))
	require.NoError(t, x.indexer.Sweep(ctx))
	status, answer := r.call(t, "GET", "/vor/v1/senders?state=active", admin, nil)
	require.Equal(t, 200, status, answer)
	id := answer["senders"].([]any)[0].(map[string]any)["id"].(string)
	stream := "/vor/v1/senders/" + id + "/streams/" + run
	status, answer = r.call(t, "GET", stream+"/records?content=true", admin, nil)
	require.Equal(t, 200, status, answer)
	keys, segments := "key/"+deviceOne+"/"+run+"/", c.under(t, "seg/"+deviceOne+"/"+run+"/")
	require.Len(t, c.under(t, keys), 1)
	require.NotEmpty(t, segments)
	records := 0
	for _, row := range x.tables(t)["records"] {
		if strings.Contains(row, run) {
			records++
		}
	}
	require.EqualValues(t, last, records)

	// Only the owner deletes.
	act := "/vor/v1/acts/senders/" + id + "/streams/" + run + "/delete"
	status, answer = c.call(t, "POST", act, admin, map[string]any{"reason": "the customer asked for it"})
	require.Equal(t, [2]any{403, "forbidden"}, [2]any{status, answer["code"]})
	status, answer = c.call(t, "POST", act, s.issuer.Token(t, map[string]any{"role": "developer"}), map[string]any{"reason": "the customer asked for it"})
	require.Equal(t, [2]any{403, "forbidden"}, [2]any{status, answer["code"]})
	status, answer = c.call(t, "POST", act, owner, map[string]any{})
	require.Equal(t, [2]any{400, "invalid_request"}, [2]any{status, answer["code"]})
	status, answer = c.call(t, "POST", "/vor/v1/acts/senders/"+id+"/streams/"+d.NewRun(t)+"/delete", owner, map[string]any{"reason": "no such run"})
	require.Equal(t, [2]any{404, "stream_not_found"}, [2]any{status, answer["code"]})
	require.Empty(t, s.tombstones(t))

	status, answer = c.call(t, "POST", act, owner, map[string]any{"reason": "the customer asked for it"})
	require.Equal(t, 200, status, answer)
	require.Equal(t, "removed", answer["state"])
	require.Equal(t, [4]any{id, deviceOne, run, "request"}, [4]any{answer["sender"], answer["device_id"], answer["stream"], answer["cause"]})
	require.Equal(t, [2]any{1.0, float64(last)}, [2]any{answer["first"], answer["last"]})
	removed, err := time.Parse(time.RFC3339Nano, answer["removed_at"].(string))
	require.NoError(t, err)
	complete, err := time.Parse(time.RFC3339Nano, answer["complete_on"].(string))
	require.NoError(t, err)
	require.Equal(t, 35*24*time.Hour, complete.Sub(removed))
	require.NotEmpty(t, answer["remains"])
	deletion := answer["id"].(string)

	stones := s.tombstones(t)
	require.Len(t, stones, 1)
	require.NotContains(t, string(stones[0].Line), "the customer asked for it")
	require.Empty(t, c.under(t, keys), "the data keys are gone from the store")
	require.Len(t, c.under(t, "key/"+deviceOne+"/"+other+"/"), 1)
	require.Equal(t, segments, c.under(t, "seg/"+deviceOne+"/"+run+"/"), "the segments stay")
	require.Equal(t, []string{deletion + " " + deviceOne + " " + run}, s.read(t, "SELECT id || ' ' || device_id || ' ' || stream FROM vor_deletion WHERE removed_at > 0"))
	select {
	case m := <-told:
		require.Equal(t, "vor.stream.deleted", m.Type)
		require.Contains(t, string(m.Data), deletion)
		require.NotContains(t, string(m.Data), "the customer asked for it")
	case <-time.After(30 * time.Second):
		t.Fatal("no event of the deletion came")
	}

	// A second deletion is the first one again.
	status, answer = c.call(t, "POST", act, owner, map[string]any{"reason": "once more"})
	require.Equal(t, 200, status, answer)
	require.Equal(t, deletion, answer["id"])
	require.Len(t, s.tombstones(t), 1)

	// Nothing of the run is given out, and it takes nothing.
	for _, path := range []string{"", "/records", "/records?content=true"} {
		status, answer = r.call(t, "GET", stream+path, admin, nil)
		require.Equal(t, [2]any{410, "stream_deleted"}, [2]any{status, answer["code"]}, path)
	}
	status, answer = r.call(t, "POST", stream+"/verify", admin, nil)
	require.Equal(t, [2]any{410, "stream_deleted"}, [2]any{status, answer["code"]})
	status, answer = r.call(t, "POST", "/vor/v1/exports", admin, map[string]any{"sender": id, "stream": run})
	require.Equal(t, [2]any{410, "stream_deleted"}, [2]any{status, answer["code"]})
	d.Add(t, run, 1)
	next := d.Seal(t, run)
	status, answer, _ = c.post(t, enrols, d.Batch(t, run, last+1, next))
	require.Equal(t, [2]any{410, "stream_deleted"}, [2]any{status, answer["code"]})
	status, answer = r.call(t, "GET", "/vor/v1/senders/"+id+"/streams/"+other+"/records?content=true", admin, nil)
	require.Equal(t, 200, status, answer)

	// The index holds nothing that came out of the records, and says that the stream was deleted.
	require.NoError(t, x.indexer.Sweep(ctx))
	tables := x.tables(t)
	for _, row := range tables["records"] {
		require.NotContains(t, row, run)
	}
	found := false
	for _, row := range tables["streams"] {
		if strings.Contains(row, run) {
			found = true
			require.True(t, strings.HasSuffix(row, " deleted"), row)
		}
	}
	require.True(t, found)
	// Built again from the ledger it is the same: the segments of the run open no more.
	again := c.index(t)
	require.NoError(t, again.indexer.Sweep(ctx))
	require.Equal(t, tables, again.tables(t))

	// The chain holds with the tombstone in it.
	var blocks [][]byte
	var ids []string
	keysOf, err := s.inside(t).openKeys(ctx)
	require.NoError(t, err)
	for _, signer := range keysOf.signers {
		ids = append(ids, signer.Public().ID())
	}
	top, _ := s.blocks(t)
	for n := int64(1); n <= top; n++ {
		stored, err := c.objects.Get(ctx, ledger.Key(n))
		require.NoError(t, err)
		block, err := io.ReadAll(stored)
		require.NoError(t, err)
		require.NoError(t, stored.Close())
		blocks = append(blocks, block)
	}
	report, err := checks.CheckLedger(blocks, ids, nil)
	require.NoError(t, err)
	require.Equal(t, 0, report.Exit(), report.Verdict())
	require.Contains(t, strings.Join(report.Said, "\n"), "a tombstone ends the records 1 to "+strconv.FormatInt(last, 10)+" of the stream "+run)

	// A hold in the ledger refuses a deletion, for the owner too, also after its row was removed by hand.
	hold := func(state string) record.Value {
		members := []record.Member{text("kind", "hold"), text("id", "vh_one"), text("scope", "stream"), text("device_id", deviceOne), text("stream", other)}
		return record.ObjectValue(append(members, text("state", state))...)
	}
	line, err := record.ObjectValue(record.Field("classes", record.ArrayValue()), record.Field("holds", record.ArrayValue(record.ObjectValue(
		text("id", "vh_one"), text("scope", "stream"), text("device_id", deviceOne), text("stream", other))))).Canonical()
	require.NoError(t, err)
	_, err = c.ledger.Append(ctx, hold("sha384:"+record.DigestOf(line).SHA384))
	require.NoError(t, err)
	held := "/vor/v1/acts/senders/" + id + "/streams/" + other + "/delete"
	status, answer = c.call(t, "POST", held, owner, map[string]any{"reason": "a reason"})
	require.Equal(t, [2]any{409, "held"}, [2]any{status, answer["code"]})
	require.NoError(t, c.service.Rules.Keep(ctx))
	require.Equal(t, []string{"vh_one"}, s.read(t, "SELECT id FROM vor_hold"))
	_, err = c.db.Exec(ctx, rq.Stmt{SQL: "DELETE FROM vor_hold"})
	require.NoError(t, err)
	require.NoError(t, c.service.Rules.Keep(ctx))
	require.Equal(t, []string{"vh_one"}, s.read(t, "SELECT id FROM vor_hold"), "built again from the ledger")
	status, answer = c.call(t, "POST", held, owner, map[string]any{"reason": "a reason"})
	require.Equal(t, [2]any{409, "held"}, [2]any{status, answer["code"]})

	// The installation log ends in the same way, for good, and a new run of the sender is taken.
	status, answer, _ = c.post(t, enrols, d.InstallBatch(t, 1, 0))
	require.Equal(t, 200, status, answer)
	status, answer = c.call(t, "POST", "/vor/v1/acts/senders/"+id+"/streams/install/delete", owner, map[string]any{"reason": "the log too"})
	require.Equal(t, 200, status, answer)
	require.Equal(t, [2]any{"install", "removed"}, [2]any{answer["stream"], answer["state"]})
	status, answer, _ = c.post(t, enrols, d.InstallBatch(t, 1, 0))
	require.Equal(t, [2]any{410, "stream_deleted"}, [2]any{status, answer["code"]})
	send(2)
	require.Len(t, s.tombstones(t), 2)

	// A table that was lost comes back from the ledger, with the same ids.
	_, err = c.db.Exec(ctx, rq.Stmt{SQL: "DELETE FROM vor_deletion"}, rq.Stmt{SQL: "DELETE FROM vor_deletion_applied"})
	require.NoError(t, err)
	require.NoError(t, c.deletions.Keep(ctx))
	require.Equal(t, deletion, s.read(t, "SELECT id FROM vor_deletion WHERE removed_at > 0 ORDER BY block, place")[0])
	require.Len(t, s.read(t, "SELECT id FROM vor_deletion WHERE removed_at > 0"), 2)

	// The reason of the first deletion is a note: read back, refused once its object was changed, and removed by the owner.
	require.NoError(t, c.service.Kept.Keep(ctx))
	kept := s.read(t, "SELECT note FROM vor_deletion ORDER BY block, place")[0]
	where := "/vor/v1/notes/" + kept
	status, answer = r.call(t, "GET", where, admin, nil)
	require.Equal(t, [2]any{200, "the customer asked for it"}, [2]any{status, answer["text"]}, answer)
	_, chained := s.acts(t)
	require.NotContains(t, chained, "the customer asked for it")
	object := note.Key(kept)
	body, err := c.objects.Get(ctx, object)
	require.NoError(t, err)
	good, err := io.ReadAll(body)
	require.NoError(t, err)
	require.NoError(t, body.Close())
	p := s.inside(t)
	for _, bad := range []string{"no note", ""} {
		if bad == "" {
			// A note that somebody sealed again with another text opens, and does not fit the hash in the ledger.
			bad, err = p.sealer.Seal(ctx, "odin-vor-notes", []byte(`{"at":1,"author":"vp_x","id":"`+kept+`","salt":"`+
				base64.StdEncoding.EncodeToString(make([]byte, 32))+`","text":"another reason"}`), "vor_note/"+s.stack.Tenant+"/vor/"+object)
			require.NoError(t, err)
		}
		require.NoError(t, s.stack.Blob(product).Put(ctx, object, strings.NewReader(bad), int64(len(bad))))
		status, answer = r.call(t, "GET", where, admin, nil)
		require.Equal(t, [2]any{409, "note_differs"}, [2]any{status, answer["code"]})
	}
	require.NoError(t, s.stack.Blob(product).Put(ctx, object, bytes.NewReader(good), int64(len(good))))
	status, _ = c.call(t, "POST", "/vor/v1/acts/notes/"+kept+"/remove", admin, nil)
	require.Equal(t, 403, status)
	status, answer = c.call(t, "POST", "/vor/v1/acts/notes/"+kept+"/remove", owner, nil)
	require.Equal(t, [2]any{200, "removed"}, [2]any{status, answer["state"]}, answer)
	status, answer = r.call(t, "GET", where, admin, nil)
	require.Equal(t, [2]any{404, "note_not_found"}, [2]any{status, answer["code"]})
	_, err = c.objects.Get(ctx, object)
	require.True(t, errs.Is(err, "not_found"))
	require.NotEmpty(t, s.read(t, "SELECT id FROM vor_note WHERE end_block > 0 AND removed_at > 0"))
	require.NoError(t, c.service.Kept.Rows.Empty(ctx))
	require.NoError(t, c.service.Kept.Keep(ctx))
	require.Equal(t, []string{kept}, s.read(t, "SELECT id FROM vor_note WHERE end_block > 0 AND removed_at > 0"), "made again from the ledger")
	require.NotContains(t, s.log.String(), "the customer asked for it")
}
