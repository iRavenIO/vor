//go:build integration

package app

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"maps"
	"net/http"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/vor/internal/apitest"
	"github.com/iRavenIO/vor/internal/export"
	ingestion "github.com/iRavenIO/vor/internal/ingest"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/store"
	"github.com/iRavenIO/vor/internal/verify"
)

const newKeys = "/vor/v1/acts/ledger/keys"

// takenOut gives the two files of an export of a run.
func (c *sendingCopy) takenOut(t *testing.T, admin, id, run string) (file, evidence []byte) {
	t.Helper()
	x := c.index(t)
	r := c.reading(t, x)
	require.NoError(t, c.registry.Keep(t.Context()))
	require.NoError(t, x.indexer.Sweep(t.Context()))
	rows := &store.Exports{DB: c.db, Tenant: c.stack.Tenant, Clock: clock.System{}}
	commands := &noted{queue: c.stack.Queue()}
	r.reads.Exports = &export.Service{Runs: r.reads, Index: x.rows, Chain: c.reader, Files: c.objects, Sealed: c.objects, Rows: rows,
		Commands: commands, Clock: clock.System{}, Tenant: c.stack.Tenant, Origin: c.issuer.Base, KeepHours: func() int64 { return 24 },
		Start: func(one func()) { one() }}
	status, answer := r.call(t, "POST", "/vor/v1/exports", admin, map[string]any{"sender": id, "stream": run})
	require.Equal(t, 202, status, answer)
	require.Len(t, commands.sent, 1)
	exporter := &ingestion.Exporter{Exports: rows, People: c.people, Ledger: c.ledger, Blocks: c.reader, Events: c.stack.Queue()}
	require.NoError(t, exporter.Note(t.Context(), commands.sent[0]))
	status, answer = r.call(t, "GET", "/vor/v1/exports/"+answer["id"].(string), admin, nil)
	require.Equal(t, 200, status, answer)
	files := answer["files"].([]any)
	require.Len(t, files, 2)
	return fetched(t, files[0].(map[string]any)), fetched(t, files[1].(map[string]any))
}

// idsAt gives the ids of the keys of an epoch.
func (s *sending) idsAt(t *testing.T, epoch int64) (out []string) {
	t.Helper()
	keys, err := s.reader.Keys(t.Context(), epoch)
	require.NoError(t, err)
	for id := range keys {
		out = append(out, id)
	}
	return out
}

func signersOf(t *testing.T, header string) (out []string) {
	t.Helper()
	signed, err := base64.StdEncoding.DecodeString(header)
	require.NoError(t, err)
	v, err := record.Parse(signed, record.MaxLine)
	require.NoError(t, err)
	for _, one := range v.Get("signatures").Items() {
		id, _ := one.Get("key_id").Text()
		out = append(out, id)
	}
	return out
}

// closeKeys makes the pair of an epoch one that the key service does not open.
func (s *sending) closeKeys(t *testing.T, epoch int64) {
	t.Helper()
	_, err := s.db.Exec(t.Context(), rq.Stmt{SQL: "UPDATE vor_receipt_key SET sealed_private = (SELECT o.sealed_private FROM vor_receipt_key o " +
		"WHERE o.epoch = ? AND o.alg = 'ml-dsa-87') WHERE epoch = ?", Args: []any{epoch, epoch}})
	require.NoError(t, err)
}

// The owner replaces the receipt keys, for each of the three reasons. Two copies go on with the new ones, and the program
// for the check says of the evidence from before and after what it is worth.
func TestKeys_TheOwnerReplacesThem(t *testing.T) {
	for reason, exit := range map[string]int{ledger.Changed: 0, ledger.Stolen: 3, ledger.Lost: 3} {
		t.Run(reason, func(t *testing.T) {
			s := prepare(t).sending(t)
			one, two := s.copy(t), s.copy(t)
			_, _, admin := s.tokens(t)
			owner := s.issuer.Token(t, map[string]any{"role": "owner"})
			d := one.device(t, owner, admin, deviceOne, 1)
			run := d.NewRun(t)
			d.Add(t, run, 3)
			last := d.Seal(t, run)
			status, answer, _ := one.post(t, owner, d.Batch(t, run, 1, last))
			require.Equal(t, 200, status, answer)
			require.NoError(t, one.registry.Keep(t.Context()))
			id := s.read(t, "SELECT id FROM vor_sender")[0]
			file, before := one.takenOut(t, admin, id, run)
			old := s.idsAt(t, 1)
			in := verify.RunFiles{Run: file, Evidence: before, SenderKeys: idsOfSender(d), VorKeys: old}
			r, err := verify.CheckRun(in)
			require.NoError(t, err)
			require.Equal(t, 0, r.Exit(), r.Verdict())

			for _, role := range []string{"reader", "developer", "admin"} {
				status, answer = one.call(t, "POST", newKeys, s.issuer.Token(t, map[string]any{"role": role}), map[string]any{"reason": reason})
				require.Equal(t, [2]any{403, "forbidden"}, [2]any{status, answer["code"]}, role)
			}
			status, _ = one.call(t, "POST", newKeys, owner, map[string]any{"reason": "bored"})
			require.Equal(t, 400, status)
			// A block of another run stands between the receipt and the new keys. The evidence of this run does not show it.
			other := d.NewRun(t)
			d.Add(t, other, 1)
			status, answer, _ = one.post(t, owner, d.Batch(t, other, 1, d.Seal(t, other)))
			require.Equal(t, 200, status, answer)
			d.Add(t, run, 2)
			more := d.Batch(t, run, last+1, d.Seal(t, run))
			if reason == ledger.Lost {
				status, answer = one.call(t, "POST", newKeys, owner, map[string]any{"reason": reason})
				require.Equal(t, [2]any{409, "receipt_keys_open"}, [2]any{status, answer["code"]})
				s.closeKeys(t, 1)
				one.stop()
				two.stop()
				one, two = s.copy(t), s.copy(t)
				status, answer, _ = two.post(t, owner, more)
				require.Equal(t, [2]any{503, "receipt_keys_closed"}, [2]any{status, answer["code"]}, answer)
				status, answer = one.call(t, "POST", newKeys, owner, map[string]any{"reason": ledger.Changed})
				require.Equal(t, [2]any{503, "receipt_keys_closed"}, [2]any{status, answer["code"]}, answer)
			}
			told := s.eventsOf(t, "odin.vor.ledger.keys_changed")
			status, answer = one.call(t, "POST", newKeys, owner, map[string]any{"reason": reason})
			require.Equal(t, 200, status, answer)
			require.Equal(t, 2.0, answer["epoch"])
			fresh := s.idsAt(t, 2)
			require.NotSubset(t, old, fresh)
			want := append([]string{}, fresh...)
			if reason != ledger.Lost {
				want = append(want, old...)
			}
			require.ElementsMatch(t, want, signersOf(t, answer["header"].(string)))
			select {
			case m := <-told:
				require.Contains(t, string(m.Data), `"reason":"`+reason+`"`)
				s.noOpenSecretIn(t, string(m.Data))
			case <-time.After(30 * time.Second):
				t.Fatal("no event of the new keys came")
			}

			// The copy that did not make the keys signs with them.
			status, answer, _ = two.post(t, owner, more)
			require.Equal(t, 200, status, answer)
			require.ElementsMatch(t, fresh, signersOf(t, answer["receipt"].(map[string]any)["header"].(string)))

			// The old evidence is worth with the old ids what it was, and with the new ones alone nothing.
			in.VorKeys = fresh
			r, err = verify.CheckRun(in)
			require.NoError(t, err)
			require.Equal(t, 1, r.Exit(), r.Verdict())
			in.Run, in.Evidence = two.takenOut(t, admin, id, run)
			r, err = verify.CheckRun(in)
			require.NoError(t, err)
			require.Equal(t, exit, r.Exit(), r.Verdict())
			if exit != 0 {
				require.Equal(t, "record proven, time of receipt needs the full ledger", r.Verdict())
			}
			top, _ := s.blocks(t)
			var files [][]byte
			stored := s.stored(t)
			for n := int64(1); n <= top; n++ {
				files = append(files, stored[ledger.Key(n)])
			}
			full, err := verify.CheckLedger(files, fresh, nil)
			require.NoError(t, err)
			require.Equal(t, verify.Proven, full.State, full.Verdict())

			rows, err := json.Marshal(s.read(t, "SELECT sealed_private || public_key || key_id FROM vor_receipt_key"))
			require.NoError(t, err)
			s.noOpenSecretIn(t, string(rows)+s.log.String()+string(bytes.Join(files, nil)))
		})
	}
}

// noOpenSecretIn asks for the keys that can still be opened.
func (s *sending) noOpenSecretIn(t *testing.T, text string) {
	t.Helper()
	p := s.inside(t)
	signers, err := pairs{p}.Open(t.Context(), 2)
	require.NoError(t, err)
	require.Len(t, signers, 2)
	all, err := p.keys.All(t.Context())
	require.NoError(t, err)
	for _, k := range ofEpoch(all, 2) {
		private, err := p.sealer.Open(t.Context(), sealKey, k.SealedPrivate, place(p.tenant, k))
		require.NoError(t, err)
		require.NotContains(t, text, string(private))
		require.NotContains(t, text, base64.StdEncoding.EncodeToString(private))
	}
}

func idsOfSender(d *apitest.Sender) (out []string) {
	for id := range d.Keys() {
		out = append(out, id)
	}
	return out
}

// The program is ready while its keys are closed: the owner has to reach it to say that they are lost.
func TestIngest_RunsWithClosedKeys(t *testing.T) {
	s := prepare(t).sending(t)
	s.closeKeys(t, 1)
	internal := freeAddress(t)
	cmd := exec.CommandContext(t.Context(), s.program, ingest)
	cmd.Env = append(slices.Clone(s.env), "ODIN_HTTP_ADDR="+freeAddress(t), "ODIN_INTERNAL_ADDR="+internal)
	pipe, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	missing := map[string]bool{`"service.ready"`: true, `"receipt_keys.not_opened"`: true}
	for lines := bufio.NewScanner(pipe); len(missing) > 0; {
		require.True(t, lines.Scan(), "the service ended: %v", missing)
		maps.DeleteFunc(missing, func(event string, _ bool) bool { return strings.Contains(lines.Text(), event) })
	}
	answer, err := http.Get("http://" + internal + "/readyz")
	require.NoError(t, err)
	require.NoError(t, answer.Body.Close())
	require.Equal(t, http.StatusOK, answer.StatusCode)
	require.Empty(t, s.stored(t), "nothing is written")
}
