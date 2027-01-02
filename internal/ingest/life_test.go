package ingest

import (
	"encoding/base64"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/vor/internal/apitest"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/persons"
)

// changeOf signs a statement with which a device goes from the keys of one seed to those of another. by are the seeds of
// those who sign it.
func changeOf(t *testing.T, device, nonce string, old, next byte, by []byte, change func(m map[string]record.Value)) []byte {
	t.Helper()
	var previous []record.Value
	for _, s := range signers(t, old) {
		previous = append(previous, record.TextValue(s.Public().ID()))
	}
	signed := statement(t, next, device, nonce, func(m map[string]record.Value) {
		m["previous"] = record.ArrayValue(previous...)
		if change != nil {
			change(m)
		}
	})
	all, err := record.Parse(signed, domain.MaxStatement)
	require.NoError(t, err)
	members := slices.DeleteFunc(slices.Clone(all.Members()), func(m record.Member) bool { return m.Name == "signatures" })
	var sign []record.Signer
	for _, seed := range by {
		sign = append(sign, signers(t, seed)...)
	}
	signed, err = record.Sign(record.PrefixKeyChange, record.ObjectValue(members...), sign...)
	require.NoError(t, err)
	return signed
}

// After a change only a seal of the new keys brings a receipt. What the old ones sealed before stays as it is, also when
// it comes again.
func TestChangeKeys_TheSealsAfterIt(t *testing.T) {
	w := newWaiting(t)
	c, d, ctx := w.c, w.d, t.Context()
	c.Index = &viaLedger{c: c}
	run := d.NewRun(t)
	d.Add(t, run, 3)
	first := d.Seal(t, run)
	before := w.sealed(d, run, 1, first)
	held, err := c.Take(ctx, anna, before)
	require.NoError(t, err)
	d.Add(t, run, 2)
	second := d.Seal(t, run)
	late := w.sealed(d, run, first+1, second)

	signed := changeOf(t, w.device, w.nonce(c, anna), 11, 51, []byte{11, 51}, nil)
	is, err := c.ChangeKeys(ctx, anna, w.device, signed)
	require.NoError(t, err)
	again, err := c.ChangeKeys(ctx, anna, w.device, signed)
	require.NoError(t, err)
	require.Equal(t, is.KeyIDs(), again.KeyIDs())
	acts := w.said()
	require.Len(t, slices.DeleteFunc(slices.Clone(acts), func(a string) bool { return a != actKeysChanged }), 1, "%v", acts)
	now, err := c.Own(ctx, anna, w.device)
	require.NoError(t, err)
	require.Len(t, now.Past, 2)
	require.Equal(t, now.Past[0].Until, now.Keys[0].From)
	require.NoError(t, c.Registry.Keep(ctx))
	require.Contains(t, w.told.order, "keys_changed")

	_, err = c.Take(ctx, anna, late)
	require.Equal(t, "batch_refused", codeOf(err))
	require.Equal(t, reasonSeal, detailsOf(t, err)["reason"])
	repeated, err := c.Take(ctx, anna, before)
	require.NoError(t, err)
	require.Equal(t, held.Block, repeated.Block)
	require.EqualValues(t, first, repeated.Repeated)
	// Who has the old keys alone cannot end the stream with another history of it.
	thief := apitest.NewSender(t, w.device, 11)
	thief.Run(t, run)
	thief.Add(t, run, 1)
	_, err = c.Take(ctx, anna, w.sealed(thief, run, 1, thief.Seal(t, run)))
	require.Equal(t, "batch_refused", codeOf(err))
	require.Equal(t, reasonHash, detailsOf(t, err)["reason"])

	d.Signers = signers(t, 51)
	d.Add(t, run, 1)
	last := d.Seal(t, run)
	// The old seal that came too late is no fault beside a new one that covers its record. Behind the new one it is.
	b := late
	b.Records, _ = d.Lines(t, run, first+1, last)
	head := record.HashOf(b.Records[0])
	b.Seals = [][]byte{sealOf(t, signers(t, 51), w.device, run, head, first+1), late.Seals[len(late.Seals)-1]}
	_, err = c.Take(ctx, anna, b)
	require.Equal(t, reasonSeal, detailsOf(t, err)["reason"])
	_, seals := d.Lines(t, run, last, last)
	b.Seals = append(late.Seals, seals...)
	took, err := c.Take(ctx, anna, b)
	require.NoError(t, err)
	require.Equal(t, last, took.Seq)

	// The tables hold both pairs, and a copy that starts with them agrees with the ledger.
	require.NoError(t, c.Registry.Keep(ctx))
	c.stop()
	other := w.copy()
	from, err := other.Own(ctx, anna, w.device)
	require.NoError(t, err)
	require.Equal(t, now.AllKeys(), from.AllKeys())
	require.NoError(t, other.Registry.Check(ctx))
	require.Empty(t, w.told.on[DifferAlert])
	// A changed row of an old key is seen.
	w.db.change(is.ID, func(s *domain.Sender) { s.Past = slices.Clone(s.Past); s.Past[0].Until--; s.Past[1].Until-- })
	require.NoError(t, other.Registry.Check(ctx))
	require.Contains(t, w.told.raised, DifferAlert)
}

// The keys change between the check of a batch and its block. Nothing under the old seal is entered.
func TestChangeKeys_WhileABatchIsTaken(t *testing.T) {
	w := newWaiting(t)
	c, d, ctx := w.c, w.d, t.Context()
	run := d.NewRun(t)
	d.Add(t, run, 3)
	b := w.sealed(d, run, 1, d.Seal(t, run))
	signed := changeOf(t, w.device, w.nonce(c, anna), 11, 51, []byte{11, 51}, nil)
	c.Between = func(step string) {
		if step == "copied" {
			c.Between = nil
			_, err := c.ChangeKeys(ctx, anna, w.device, signed)
			require.NoError(t, err)
		}
	}
	_, err := c.Take(ctx, anna, b)
	require.Equal(t, "batch_refused", codeOf(err))
	require.Equal(t, reasonSeal, detailsOf(t, err)["reason"])
	require.Zero(t, w.head(run).Seq)
	require.Empty(t, c.Registry.under)
}

// New keys and records under the old ones do not come into one block.
func TestJudge_NewKeysBesideRecords(t *testing.T) {
	w := newWaiting(t)
	c := w.c
	require.NoError(t, c.Ledger.Follow(t.Context()))
	signed := changeOf(t, w.device, w.nonce(c, anna), 11, 51, []byte{11, 51}, nil)
	st, err := domain.ReadKeyChange(signed, c.Registry.now.senders[c.Registry.now.devices[w.device]].Keys)
	require.NoError(t, err)
	of := func(v record.Value) ledger.Entry {
		e, err := ledger.NewEntry(v)
		require.NoError(t, err)
		return e
	}
	id := c.Registry.now.devices[w.device]
	change := of(entry(actKeysChanged, id, w.device, record.ObjectValue(text("kind", "system")), keysField(st.Keys), statementField(signed)))
	records := of(segmentOf(w.device, "run_01JABCDEFGHJKMNPQRSTVWXYZ0", 1, 2))
	require.Equal(t, []error{nil, errMoved}, c.Registry.Judge([][]ledger.Entry{{records}, {change}}))
	require.Equal(t, []error{nil, nil}, c.Registry.Judge([][]ledger.Entry{{change}, {records}}), "nothing says that it is sealed by the old ones")
}

func TestChangeKeys_WhatIsRefused(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	both := []byte{11, 51}
	for name, signed := range map[string][]byte{
		"by the new keys alone":     changeOf(t, w.device, w.nonce(c, anna), 11, 51, []byte{51}, nil),
		"by the old keys alone":     changeOf(t, w.device, w.nonce(c, anna), 11, 51, []byte{11}, nil),
		"by others beside them":     changeOf(t, w.device, w.nonce(c, anna), 11, 51, []byte{11, 51, 61}, nil),
		"for other old keys":        changeOf(t, w.device, w.nonce(c, anna), 61, 51, []byte{61, 51}, nil),
		"for the same keys":         changeOf(t, w.device, w.nonce(c, anna), 11, 11, []byte{11}, nil),
		"for another device":        changeOf(t, device(9), w.nonce(c, anna), 11, 51, both, nil),
		"with a nonce of another":   changeOf(t, w.device, w.nonce(c, ben), 11, 51, both, nil),
		"with a nonce of nobody":    changeOf(t, w.device, base64.StdEncoding.EncodeToString(make([]byte, 32)), 11, 51, both, nil),
		"without the old ids":       changeOf(t, w.device, w.nonce(c, anna), 11, 51, both, func(m map[string]record.Value) { m["previous"] = record.ArrayValue() }),
		"for another installation":  changeOf(t, w.device, w.nonce(c, anna), 11, 51, both, func(m map[string]record.Value) { m["audience"] = record.TextValue("https://other.test") }),
		"with a word of the caller": changeOf(t, w.device, w.nonce(c, anna), 11, 51, both, func(m map[string]record.Value) { m["word"] = record.TextValue("x") }),
		"no statement":              []byte("{}"),
	} {
		_, err := c.ChangeKeys(ctx, anna, w.device, signed)
		require.Equal(t, "statement_refused", codeOf(err), name)
	}
	good := func(from, to byte) []byte {
		return changeOf(t, w.device, w.nonce(c, anna), from, to, []byte{from, to}, nil)
	}
	_, err := c.ChangeKeys(ctx, ben, w.device, good(11, 51))
	require.Equal(t, "sender_not_found", codeOf(err))
	first := good(11, 51)
	_, err = c.ChangeKeys(ctx, anna, w.device, first)
	require.NoError(t, err)
	// Keys that were there before do not come back, and an old statement says nothing any more.
	_, err = c.ChangeKeys(ctx, anna, w.device, good(51, 11))
	require.Equal(t, "statement_refused", codeOf(err))
	_, err = c.ChangeKeys(ctx, anna, w.device, good(51, 71))
	require.NoError(t, err)
	_, err = c.ChangeKeys(ctx, anna, w.device, first)
	require.Equal(t, "statement_refused", codeOf(err))

	waits := w.enrol(c, anna, 2)
	_, err = c.ChangeKeys(ctx, anna, waits.DeviceID, changeOf(t, waits.DeviceID, w.nonce(c, anna), 12, 52, []byte{12, 52}, nil))
	require.Equal(t, "sender_pending", codeOf(err))
	_, err = c.Retire(ctx, ben, waits.ID, "lost")
	require.NoError(t, err)
	_, err = c.ChangeKeys(ctx, anna, waits.DeviceID, changeOf(t, waits.DeviceID, w.nonce(c, anna), 12, 52, []byte{12, 52}, nil))
	require.Equal(t, "sender_retired", codeOf(err))
}

// The senders of a deleted user are retired and lose their labels. Those of another stay, and the event twice does nothing.
func TestOwnerGone(t *testing.T) {
	w := newWorld(t)
	c, ctx := w.copy(), t.Context()
	user := ids.New("usr")
	gone := caller{owner: persons.Person{ID: user, Kind: persons.KindPerson}, hash: "c"}
	one, two, other := w.enrol(c, gone, 1), w.enrol(c, gone, 2), w.enrol(c, anna, 3)
	_, err := c.Approve(ctx, ben, one.ID, "", "")
	require.NoError(t, err)
	data, err := json.Marshal(map[string]string{"user": user})
	require.NoError(t, err)
	var acts []string
	for range 2 {
		require.NoError(t, c.OwnerGone(ctx, queue.Message{Data: data}))
		now, err := c.current(ctx)
		require.NoError(t, err)
		require.Equal(t, domain.SenderRetired, now.senders[one.ID].State)
		require.Equal(t, domain.SenderRetired, now.senders[two.ID].State)
		require.Equal(t, domain.SenderPending, now.senders[other.ID].State)
		require.Equal(t, map[string]string{other.ID: "a label"}, w.db.labels)
		if acts != nil {
			require.Equal(t, acts, w.said())
		}
		acts = w.said()
	}
	// An enrolment whose answer was lost comes again: the label does not come back.
	_, err = c.Enrol(ctx, gone, "a label", "device", statement(t, 11, device(1), w.nonce(c, gone), nil))
	require.NoError(t, err)
	require.NotContains(t, w.db.labels, one.ID)
	for _, bad := range []string{"", "{}", `{"user":"x"}`} {
		require.NoError(t, c.OwnerGone(ctx, queue.Message{Data: []byte(bad)}), "it would never read better")
	}
	data, err = json.Marshal(map[string]string{"user": ids.New("usr")})
	require.NoError(t, err)
	require.NoError(t, c.OwnerGone(ctx, queue.Message{Data: data}))
	require.Equal(t, acts, w.said())
}

func TestSilence_RisesAfterItsDaysAndClearsWithABatch(t *testing.T) {
	w := newWaiting(t)
	c, d, ctx := w.c, w.d, t.Context()
	w.enrol(c, anna, 2) // it waits for its approval, and that has an alert of its own
	silent := func() map[string]any {
		t.Helper()
		require.NoError(t, c.Silence.Check(ctx))
		return w.told.on[SilentAlert]
	}
	require.Empty(t, silent())
	w.clock.Add(14*24*time.Hour - time.Second)
	require.Empty(t, silent())
	w.clock.Add(time.Second)
	now, err := c.Own(ctx, anna, w.device)
	require.NoError(t, err)
	require.Equal(t, map[string]any{"senders": []string{now.ID}, "count": 1}, silent())

	run := d.NewRun(t)
	d.Add(t, run, 2)
	b := w.sealed(d, run, 1, d.Seal(t, run))
	_, err = c.Take(ctx, ben, b)
	require.Error(t, err)
	require.NotEmpty(t, silent(), "a batch that is refused is none")
	_, err = c.Take(ctx, anna, b)
	require.NoError(t, err)
	require.Empty(t, silent())
	w.clock.Add(14 * 24 * time.Hour)
	require.NotEmpty(t, silent())
	_, err = c.Retire(ctx, ben, now.ID, "done")
	require.NoError(t, err)
	require.Empty(t, silent(), "a retired sender has nothing to say")
}
