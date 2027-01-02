//go:build integration

package app

import (
	"context"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/vor/internal/apitest"
	ingestion "github.com/iRavenIO/vor/internal/ingest"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/stamp"
	"github.com/iRavenIO/vor/internal/stamp/stamptest"
	"github.com/iRavenIO/vor/internal/store"
	"github.com/iRavenIO/vor/internal/verify"
)

// keyChange is a statement with which a device goes from old keys to others.
func keyChange(t *testing.T, audience, device, nonce string, old, next []record.Signer, by ...record.Signer) string {
	t.Helper()
	field := func(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }
	var keys, previous []record.Value
	for _, s := range next {
		keys = append(keys, record.ObjectValue(field("alg", s.Public().Algorithm()), field("key_id", s.Public().ID()),
			field("public_key", base64.StdEncoding.EncodeToString(s.Public().Raw()))))
	}
	for _, s := range old {
		previous = append(previous, record.TextValue(s.Public().ID()))
	}
	signed, err := record.Sign(record.PrefixKeyChange, record.ObjectValue(field("audience", audience), field("device_id", device),
		record.Field("keys", record.ArrayValue(keys...)), field("nonce", nonce), record.Field("previous", record.ArrayValue(previous...)),
		field("schema", "aviary-key-change/v1"), record.Field("ts", record.WholeValue(time.Now().UnixMicro()))), by...)
	require.NoError(t, err)
	return base64.StdEncoding.EncodeToString(signed)
}

// A run goes on over a change of the keys. Its export is proven with the key ids that the device began with.
func TestSender_ChangesItsKeys(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	owner, other, admin := s.tokens(t)
	d := c.device(t, owner, admin, deviceOne, 1)
	old, next := d.Signers, apitest.SignersOf(t, 33)
	first := idsOfSender(d)
	run := d.NewRun(t)
	d.Add(t, run, 3)
	last := d.Seal(t, run)
	status, answer, _ := c.post(t, owner, d.Batch(t, run, 1, last))
	require.Equal(t, 200, status, answer)

	path := "/vor/v1/ingest/senders/" + deviceOne + "/keys"
	change := func(token string, by ...record.Signer) (int, map[string]any) {
		return c.call(t, "POST", path, token, map[string]any{"statement": keyChange(t, s.issuer.Base, deviceOne, c.nonce(t, token), old, next, by...)})
	}
	for name, by := range map[string][]record.Signer{"the new alone": next, "the old alone": old} {
		status, answer = change(owner, by...)
		require.Equal(t, [2]any{422, "statement_refused"}, [2]any{status, answer["code"]}, name)
	}
	both := append(append([]record.Signer{}, old...), next...)
	status, answer = change(other, both...)
	require.Equal(t, [2]any{404, "sender_not_found"}, [2]any{status, answer["code"]})
	told := s.eventsOf(t, "odin.vor.sender.keys_changed")
	status, answer = change(owner, both...)
	require.Equal(t, 200, status, answer)
	require.NoError(t, c.registry.Keep(t.Context()))
	select {
	case m := <-told:
		require.Contains(t, string(m.Data), deviceOne)
	case <-time.After(30 * time.Second):
		t.Fatal("no event of the new keys came")
	}
	require.ElementsMatch(t, []string{next[0].Public().ID(), next[1].Public().ID()}, s.read(t, "SELECT key_id FROM vor_sender_key WHERE until_block = 0"))
	require.Len(t, s.read(t, "SELECT key_id FROM vor_sender_key WHERE until_block > 0"), 2)

	// Another copy begins with the tables. It refuses a new record under an old seal, and takes one under the new keys.
	c.stop()
	c = s.copy(t)
	stale := apitest.NewSender(t, deviceOne, 1)
	stale.NewRun(t)
	lone := stale.NewRun(t)
	stale.Add(t, lone, 1)
	status, answer, _ = c.post(t, owner, stale.Batch(t, lone, 1, stale.Seal(t, lone)))
	require.Equal(t, [2]any{422, "batch_refused"}, [2]any{status, answer["code"]}, answer)
	d.Rekey(t, next, run)
	d.Add(t, run, 2)
	status, answer, _ = c.post(t, owner, d.Batch(t, run, last+1, d.End(t, run)))
	require.Equal(t, 200, status, answer)
	require.NoError(t, c.registry.Check(t.Context()))

	id := s.read(t, "SELECT id FROM vor_sender")[0]
	in := verify.RunFiles{SenderKeys: first, VorKeys: s.idsAt(t, 1)}
	in.Run, in.Evidence = c.takenOut(t, admin, id, run)
	r, err := verify.CheckRun(in)
	require.NoError(t, err)
	require.Equal(t, verify.Proven, r.State, "%s %v", r.Verdict(), r.Said)
}

// The user of a sender is deleted. The sender is retired, its label is gone, and what it sent is still read.
func TestSender_OfADeletedUser(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	user := ids.New("usr")
	_, _, admin := s.tokens(t)
	owner := s.issuer.Token(t, map[string]any{"sub": user})
	d := c.device(t, owner, admin, deviceOne, 1)
	run := d.NewRun(t)
	d.Add(t, run, 3)
	last := d.Seal(t, run)
	status, answer, _ := c.post(t, owner, d.Batch(t, run, 1, last))
	require.Equal(t, 200, status, answer)
	require.Equal(t, []string{"l"}, s.read(t, "SELECT label FROM vor_sender_label"))
	data, err := json.Marshal(map[string]string{"user": user})
	require.NoError(t, err)
	top := int64(0)
	for range 2 {
		require.NoError(t, c.service.OwnerGone(t.Context(), queue.Message{Data: data}))
		require.NoError(t, c.registry.Keep(t.Context()))
		require.Empty(t, s.read(t, "SELECT label FROM vor_sender_label"))
		require.Equal(t, []string{"retired"}, s.read(t, "SELECT state FROM vor_sender"))
		n, _ := s.blocks(t)
		if top > 0 {
			require.Equal(t, top, n, "the event twice writes nothing more")
		}
		top = n
	}
	x := c.index(t)
	require.NoError(t, x.indexer.Sweep(t.Context()))
	r := c.reading(t, x)
	id := s.read(t, "SELECT id FROM vor_sender")[0]
	status, answer = r.call(t, "GET", "/vor/v1/senders/"+id+"/streams/"+run+"/records", admin, nil)
	require.Equal(t, 200, status, answer)
	require.Len(t, answer["records"], int(last))
}

// When a sender was heard is kept in the table, and an earlier time does not take a later one back.
func TestSilence_KeepsWhenASenderWasHeard(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	rows := &store.Senders{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}}
	var _ ingestion.HeardRows = rows
	require.NoError(t, rows.Hear(t.Context(), 2000, "snd_a", "snd_b"))
	require.NoError(t, rows.Hear(t.Context(), 1000, "snd_a"))
	require.NoError(t, rows.Hear(t.Context(), 3000, "snd_b"))
	heard, err := rows.Heard(t.Context())
	require.NoError(t, err)
	require.Equal(t, map[string]int64{"snd_a": 2000, "snd_b": 3000}, heard)
}

// A run is taken out between two stamps of an authority. Its two files alone say between which two times it was held.
func TestExport_BetweenTwoTimeStamps(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	owner, _, admin := s.tokens(t)
	d := c.device(t, owner, admin, deviceOne, 1)
	a := stamptest.New(t, stamptest.ECDSA, time.Now)
	address, transport := a.Serve(t)
	watch := s.inside(t).stamping(c.ledger, c.reader)
	watch.Alerts = &alerted{on: map[string]any{}}
	watch.Address = func() string { return address }
	watch.Certs = func() []string { return []string{stamptest.PEM(a.Root)} }
	watch.Every = func() time.Duration { return 0 }
	watch.Ask = func(ctx context.Context, address string, hash []byte) ([]byte, *big.Int, error) {
		return stamp.Ask(ctx, transport, address, hash)
	}
	idle := func() {
		_, err := c.ledger.Append(t.Context(), record.ObjectValue(record.Field("kind", record.TextValue(ledger.KindClock)),
			record.Field("state", record.TextValue("unknown")), record.Field("sources", record.ArrayValue())))
		require.NoError(t, err)
	}
	watch.Look(t.Context())
	idle()
	run := d.NewRun(t)
	last := int64(0)
	for range 2 {
		d.Add(t, run, 2)
		from := last + 1
		last = d.Seal(t, run)
		status, answer, _ := c.post(t, owner, d.Batch(t, run, from, last))
		require.Equal(t, 200, status, answer)
		idle()
	}
	watch.Look(t.Context())
	idle()

	require.NoError(t, c.registry.Keep(t.Context()))
	in := verify.RunFiles{SenderKeys: idsOfSender(d), VorKeys: s.idsAt(t, 1), Authorities: []*x509.Certificate{a.Root}}
	in.Run, in.Evidence = c.takenOut(t, admin, s.read(t, "SELECT id FROM vor_sender")[0], run)
	r, err := verify.CheckRun(in)
	require.NoError(t, err)
	require.Equal(t, verify.NotEnded, r.State, r.Verdict())
	require.Condition(t, func() bool {
		return slices.ContainsFunc(r.Said, func(line string) bool {
			return strings.HasPrefix(line, "held after ") && strings.Contains(line, " and before ") && strings.HasSuffix(line, `by "Test time stamps"`)
		})
	}, "%v", r.Said)
}
