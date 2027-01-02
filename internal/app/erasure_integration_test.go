//go:build integration

package app

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/verify"
)

// Over the real stores: a person deletes a stream, and then somebody erases that person. What a hold keeps stays, the opening
// stays for the floor of acts, and all of it ends by itself later. Then nothing says who the person was.
func TestErasure_OfSomebodyWhoActed(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	ctx := t.Context()
	anna := s.issuer.Token(t, map[string]any{"sub": ids.New("usr"), "role": "owner"})
	boss := s.issuer.Token(t, map[string]any{"sub": ids.New("usr"), "role": "owner"})
	d := c.device(t, anna, boss, deviceOne, 1)
	x := c.index(t)
	r := c.reading(t, x)
	sent := func() string {
		t.Helper()
		run := d.NewRun(t)
		d.Add(t, run, 3)
		status, answer, _ := c.post(t, anna, d.Batch(t, run, 1, d.Seal(t, run)))
		require.Equal(t, 200, status, answer)
		return run
	}
	act := func(c *sendingCopy, path, token string, body map[string]any) map[string]any {
		t.Helper()
		status, answer := c.call(t, "POST", "/vor/v1/acts/"+path, token, body)
		require.Equal(t, 200, status, answer)
		return answer
	}
	gone, held, free := sent(), sent(), sent()
	require.NoError(t, c.registry.Keep(ctx))
	id := s.read(t, "SELECT id FROM vor_sender")[0]
	ref := s.read(t, "SELECT owner_ref FROM vor_sender")[0]
	act(c, "senders/"+id+"/streams/"+gone+"/delete", anna, map[string]any{"reason": "the words of anna"})
	hold := act(c, "holds", boss, map[string]any{"scope": "stream", "sender": id, "stream": held, "reason": "a case"})
	openings := s.stored(t)

	status, answer := r.call(t, "GET", "/vor/v1/persons/"+ref+"/erasure", boss, nil)
	require.Equal(t, [2]any{404, "erasure_not_found"}, [2]any{status, answer["code"]})
	reader := s.issuer.Token(t, map[string]any{"role": "reader"})
	status, answer = c.call(t, "POST", "/vor/v1/acts/persons/"+ref+"/erase", reader, map[string]any{"reason": "asked"})
	require.Equal(t, [2]any{403, "forbidden"}, [2]any{status, answer["code"]})

	erased := act(c, "persons/"+ref+"/erase", boss, map[string]any{"reason": "asked"})
	status, shown := r.call(t, "GET", "/vor/v1/persons/"+ref+"/erasure", boss, nil)
	require.Equal(t, 200, status, shown)
	require.Equal(t, erased, shown, "both routes say the same")
	require.Equal(t, "kept", shown["state"])
	states := map[any]any{}
	for _, one := range shown["streams"].([]any) {
		states[one.(map[string]any)["stream"]] = one.(map[string]any)["state"]
	}
	require.Equal(t, map[any]any{gone: "ended", held: "kept", free: "ended"}, states)
	require.Equal(t, "held", shown["opening"].(map[string]any)["reason"])
	status, answer = r.call(t, "GET", "/vor/v1/senders/"+id+"/streams/"+free+"/records?content=true", boss, nil)
	require.Equal(t, [2]any{410, "stream_deleted"}, [2]any{status, answer["code"]})

	// The opening is there, and a reader of the ledger sees who deleted the stream.
	said := func() string {
		t.Helper()
		who := verify.Who{}
		all, err := c.people.Openings(ctx, ref)
		require.NoError(t, err)
		if len(all) > 0 {
			var file bytes.Buffer
			for _, one := range all {
				line, err := record.ObjectValue(record.Field("ref", record.TextValue(ref)), record.Field("opening", one)).Canonical()
				require.NoError(t, err)
				file.Write(append(line, '\n'))
			}
			who, err = verify.ReadWho(file.Bytes())
			require.NoError(t, err)
		}
		stored := s.stored(t)
		var blocks [][]byte
		for n := int64(1); stored[ledger.Key(n)] != nil; n++ {
			blocks = append(blocks, stored[ledger.Key(n)])
		}
		pair, err := pairs{s.inside(t)}.Open(ctx, 1)
		require.NoError(t, err)
		report, err := verify.CheckLedger(blocks, []string{pair[0].Public().ID(), pair[1].Public().ID()}, who)
		require.NoError(t, err)
		require.Equal(t, 0, report.Exit(), report.Said)
		return strings.Join(report.Said, "\n")
	}
	require.NotContains(t, said(), "actor not opened ("+ref+")")

	act(c, "holds/"+hold["id"].(string)+"/release", boss, map[string]any{"reason": "over"})
	require.NoError(t, c.service.FinishErasures(ctx))
	status, shown = r.call(t, "GET", "/vor/v1/persons/"+ref+"/erasure", boss, nil)
	require.Equal(t, 200, status, shown)
	require.Equal(t, "acts", shown["opening"].(map[string]any)["reason"])
	for _, one := range shown["streams"].([]any) {
		require.Equal(t, "ended", one.(map[string]any)["state"])
	}

	// A year later another copy ends the rest.
	c.stop()
	later := testkit.Clock(time.Now().Add(366 * 24 * time.Hour))
	s.judged = later
	c = s.copy(t)
	require.NoError(t, c.registry.Keep(ctx))
	require.NoError(t, c.service.Rules.Keep(ctx))
	require.NoError(t, c.service.FinishErasures(ctx))
	require.Contains(t, said(), "actor not opened ("+ref+")")
	for name := range s.stored(t) {
		require.NotContains(t, name, "who/"+ref)
	}
	require.Empty(t, s.read(t, "SELECT ref FROM vor_person_lookup WHERE ref = '"+ref+"'"))

	// An older copy of the store brings the opening back. A sweep removes it again.
	back := 0
	for name, body := range openings {
		if strings.HasPrefix(name, "who/"+ref) {
			_, err := s.stack.Blob(product).PutIfAbsent(ctx, name, bytes.NewReader(body), int64(len(body)))
			require.NoError(t, err)
			back++
		}
	}
	require.Positive(t, back)
	require.NoError(t, c.people.Sweep(ctx))
	for name := range s.stored(t) {
		require.NotContains(t, name, "who/"+ref)
	}

	r.reads.Clock = testkit.Clock(time.Now().Add(8 * 24 * time.Hour))
	status, shown = r.call(t, "GET", "/vor/v1/persons/"+ref+"/erasure", boss, nil)
	require.Equal(t, [2]any{200, "removed"}, [2]any{status, shown["state"]}, shown)
	r.reads.Clock = testkit.Clock(time.Now().Add(36 * 24 * time.Hour))
	_, shown = r.call(t, "GET", "/vor/v1/persons/"+ref+"/erasure", boss, nil)
	require.Equal(t, "complete", shown["state"])

	// The same person is somebody new to the ledger.
	c.device(t, anna, boss, deviceTwo, 2)
	require.NoError(t, c.registry.Keep(ctx))
	for _, owner := range s.read(t, "SELECT owner_ref FROM vor_sender WHERE device_id = '"+deviceTwo+"'") {
		require.NotEqual(t, ref, owner)
		// To end a floor of the organisation's own needs two persons, also where a deletion needs one.
		status, answer = c.call(t, "POST", "/vor/v1/acts/persons/"+owner+"/erase", boss, map[string]any{"reason": "asked", "policy": true})
		require.Equal(t, [2]any{202, "asked"}, [2]any{status, answer["state"]}, answer)
		confirm := "/vor/v1/acts/deletions/" + answer["id"].(string) + "/confirm"
		status, answer = c.call(t, "POST", confirm, boss, nil)
		require.Equal(t, [2]any{409, "same_person"}, [2]any{status, answer["code"]})
		status, answer = c.call(t, "POST", confirm, anna, nil)
		require.Equal(t, [2]any{200, owner}, [2]any{status, answer["ref"]}, answer)
	}
}

// An older copy of the store is put back from before the erasure. The owner accepts the loss, and the erasure is carried out
// again: the ledger asks for it anew, and the streams that came back end.
func TestErasure_AfterARestore(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	ctx := t.Context()
	anna := s.issuer.Token(t, map[string]any{"sub": ids.New("usr")})
	boss := s.issuer.Token(t, map[string]any{"sub": ids.New("usr"), "role": "owner"})
	d := c.device(t, anna, boss, deviceOne, 1)
	run := d.NewRun(t)
	d.Add(t, run, 3)
	status, answer, _ := c.post(t, anna, d.Batch(t, run, 1, d.Seal(t, run)))
	require.Equal(t, 200, status, answer)
	require.NoError(t, c.registry.Keep(ctx))
	ref := s.read(t, "SELECT owner_ref FROM vor_sender")[0]
	was := s.stored(t)
	status, answer = c.call(t, "POST", "/vor/v1/acts/persons/"+ref+"/erase", boss, map[string]any{"reason": "asked"})
	require.Equal(t, 200, status, answer)
	require.Empty(t, c.under(t, "key/"+deviceOne+"/"+run+"/"))
	c.stop()

	s.putBack(t, was)
	c = s.copy(t)
	status, answer = c.call(t, "POST", "/vor/v1/acts/ledger/restore", boss, nil)
	require.Equal(t, 200, status, answer)
	c.stop()
	require.NoError(t, begun(ctx, s.inside(t).restores(), s.reader))
	require.Equal(t, []string{ref}, s.read(t, "SELECT ref FROM vor_erasure_again"))
	require.NotEmpty(t, c.under(t, "key/"+deviceOne+"/"+run+"/"), "the older copy has the key again")

	c = s.copy(t)
	require.NoError(t, c.registry.Keep(ctx))
	require.NoError(t, c.service.FinishErasures(ctx))
	require.Empty(t, s.read(t, "SELECT ref FROM vor_erasure_again"))
	require.Equal(t, []string{ref}, s.read(t, "SELECT ref FROM vor_erasure"))
	require.Empty(t, c.under(t, "key/"+deviceOne+"/"+run+"/"))
	require.NoError(t, c.registry.Keep(ctx))
	require.Equal(t, []string{"retired"}, s.read(t, "SELECT state FROM vor_sender"))
}
