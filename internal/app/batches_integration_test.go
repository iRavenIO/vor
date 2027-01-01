//go:build integration

package app

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/apitest"
	"github.com/iRavenIO/vor/internal/ledger"
)

const batches = "/vor/v1/ingest/batches"

// post sends a batch and gives the status, the body and the headers of the answer.
func (c *sendingCopy) post(t *testing.T, token string, body []byte) (int, map[string]any, http.Header) {
	t.Helper()
	r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, c.url+batches, bytes.NewReader(body))
	require.NoError(t, err)
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Content-Type", "application/x-ndjson")
	answer, err := http.DefaultClient.Do(r)
	require.NoError(t, err)
	defer func() { _ = answer.Body.Close() }()
	b, err := io.ReadAll(answer.Body)
	require.NoError(t, err)
	out := map[string]any{}
	require.NoError(t, json.Unmarshal(b, &out), string(b))
	if fault, ok := out["error"].(map[string]any); ok {
		out["code"] = fault["code"]
		if details, ok := fault["details"].(map[string]any); ok {
			out["reason"], out["details"] = details["reason"], details
		}
	}
	return answer.StatusCode, out, answer.Header
}

// device enrols a sender of the caller and gives its log. With an admin it is approved too.
func (c *sendingCopy) device(t *testing.T, owner, admin, id string, seed byte) *apitest.Sender {
	t.Helper()
	status, is := c.call(t, "POST", "/vor/v1/ingest/senders", owner, map[string]any{"label": "l",
		"statement": signedStatement(t, seed, record.PrefixKeyChange, c.issuer.Base, id, c.nonce(t, owner))})
	require.Equal(t, 201, status, is)
	if admin != "" {
		status, _ = c.call(t, "POST", "/vor/v1/acts/senders/"+is["id"].(string)+"/approve", admin, nil)
		require.Equal(t, 200, status)
	}
	return apitest.NewSender(t, id, seed)
}

// stands gives the held number of a stream, as the heads say it.
func (c *sendingCopy) stands(t *testing.T, token, device, run string) int64 {
	t.Helper()
	status, answer := c.call(t, "POST", "/vor/v1/ingest/senders/"+device+"/heads", token, map[string]any{"streams": []string{run}})
	require.Equal(t, 200, status, answer)
	return int64(answer["streams"].([]any)[0].(map[string]any)["seq"].(float64))
}

// segments gives the entries of the ledger that name a stream.
func (s *sending) segments(t *testing.T, run string) (out []record.Record) {
	t.Helper()
	require.NoError(t, s.reader.Blocks(t.Context(), 0, func(b *ledger.Block) error {
		for _, e := range b.Entries {
			if stream, _ := e.Value.Get("stream").Text(); e.Kind == ledger.KindSegment && stream == run {
				r, err := record.Read(e.Line)
				require.NoError(t, err)
				out = append(out, r)
			}
		}
		return nil
	}))
	return out
}

func (s *sending) tokens(t *testing.T) (owner, other, admin string) {
	return s.issuer.Token(t, nil), s.issuer.Token(t, map[string]any{"sub": ids.New("usr")}), s.issuer.Token(t, map[string]any{"role": "admin"})
}

// A run of 2,000 records in 5 sealed batches is held, and each answer has a receipt that the two keys of Vör signed.
func TestBatches_ARunInFiveBatches(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	owner, _, admin := s.tokens(t)
	d := c.device(t, owner, admin, deviceOne, 1)
	own, err := s.inside(t).openKeys(t.Context())
	require.NoError(t, err)
	var public []record.PublicKey
	for _, k := range own.signers {
		public = append(public, k.Public())
	}
	keys := record.KeysOf(public...)

	run := d.NewRun(t)
	var last int64
	for i := range 5 {
		n := 398
		if i > 0 {
			n = 399 // the first batch has the start marker too
		}
		d.Add(t, run, n)
		first := last + 1
		last = d.Seal(t, run)
		require.EqualValues(t, 400*(i+1), last)
		status, answer, _ := c.post(t, owner, d.Batch(t, run, first, last))
		require.Equal(t, 200, status, answer)
		require.Equal(t, run, answer["stream"])
		require.EqualValues(t, 400, answer["accepted"])
		require.EqualValues(t, 0, answer["repeated"])
		require.EqualValues(t, 0, answer["waiting"])
		records, _ := d.Lines(t, run, last, last)
		held := answer["held"].(map[string]any)
		require.EqualValues(t, last, held["seq"])
		require.Equal(t, record.HashOf(records[0]).String(), held["hash"])

		receipt := answer["receipt"].(map[string]any)
		header, err := base64.StdEncoding.DecodeString(receipt["header"].(string))
		require.NoError(t, err)
		_, err = record.Open(record.PrefixReceipt, header, record.PolicyHybrid, keys)
		require.NoError(t, err, "the header of the receipt opens with the two keys of Vör")
		entries := receipt["entries"].([]any)
		require.Len(t, entries, 1)
		entry, err := record.Read([]byte(entries[0].(string)))
		require.NoError(t, err)
		require.Contains(t, receipt["entry_hashes"], record.HashOf([]byte(entries[0].(string))).String())
		text := func(name string) string { v, _ := entry.Get(name).Text(); return v }
		whole := func(name string) int64 { v, _ := entry.Get(name).Whole(); return v }
		require.Equal(t, ledger.KindSegment, text("kind"))
		require.Equal(t, deviceOne, text("device_id"))
		require.Equal(t, run, text("stream"))
		require.Equal(t, first, whole("first"))
		require.Equal(t, last, whole("last"))
		require.Equal(t, held["hash"], text("head"))
		require.True(t, strings.HasPrefix(text("object"), "seg/"+deviceOne+"/"+run+"/"), text("object"))
		require.True(t, strings.HasPrefix(text("key"), "key/"+deviceOne+"/"+run+"/"), text("key"))
		require.Regexp(t, "^sha384:", text("object_hash"))
		require.Regexp(t, "^sha384:", text("plain_hash"))
		require.Equal(t, last, whole("seal_seq"))
		require.InDelta(t, time.Now().UnixMicro(), whole("seal_ts"), float64(time.Hour.Microseconds()))
		require.NotContains(t, entries[0], `"class"`, "the class default is left out")
		require.NotContains(t, entries[0], `"ahead"`)
	}
	require.EqualValues(t, 2000, c.stands(t, owner, deviceOne, run))
	require.Len(t, s.segments(t, run), 5)
	require.Zero(t, c.service.Orphans())

	// A device whose clock is 20 minutes before that of Vör is held, and the entry says so.
	early := c.device(t, owner, admin, deviceTwo, 2)
	early.Ahead = (20 * time.Minute).Microseconds()
	run = early.NewRun(t)
	last = early.Seal(t, run)
	status, answer, _ := c.post(t, owner, early.Batch(t, run, 1, last))
	require.Equal(t, 200, status, answer)
	entries := s.segments(t, run)
	require.Len(t, entries, 1)
	ahead, ok := entries[0].Get("ahead").Bool()
	require.True(t, ok && ahead)
}

// signedSeal is a seal of any keys over any words.
func signedSeal(t *testing.T, signers []record.Signer, device, run string, head record.Hash, seq int64) []byte {
	t.Helper()
	text := func(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }
	signed, err := record.Sign(record.PrefixSeal, record.ObjectValue(text("schema", "aviary-seal/v1"), text("device_id", device),
		text("scope", record.ScopeRun), text("run_id", run), text("head", head.String()), record.Field("seq", record.WholeValue(seq)),
		record.Field("ts", record.WholeValue(time.Now().UnixMicro())), text("policy", string(record.PolicyHybrid))), signers...)
	require.NoError(t, err)
	return signed
}

// Every batch that is not what the sender wrote is refused whole, and the head stays where it was.
func TestBatches_Refused(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	owner, other, admin := s.tokens(t)
	d := c.device(t, owner, admin, deviceOne, 1)
	run := d.NewRun(t)
	d.Add(t, run, 3)
	require.EqualValues(t, 5, d.Seal(t, run))
	d.Add(t, run, 2)
	require.EqualValues(t, 8, d.Seal(t, run))
	records, seals := d.Lines(t, run, 1, 5)
	body := func(first int64, records, seals [][]byte) []byte {
		return apitest.Body(deviceOne, run, first, records, seals)
	}
	changed := func(i int, was, is string) [][]byte {
		out := bytes.Split(bytes.Join(records, []byte{'\n'}), []byte{'\n'})
		out[i] = bytes.Replace(out[i], []byte(was), []byte(is), 1)
		require.NotEqual(t, records[i], out[i])
		return out
	}
	head := record.HashOf(records[4])
	others := apitest.SignersOf(t, 9)
	for name, c1 := range map[string]struct {
		body   []byte
		status int
		code   string
		reason any
	}{
		"one changed byte":            {body(1, changed(2, "example.com", "example.org"), seals), 422, "batch_refused", "link"},
		"the last record changed":     {body(1, changed(4, "heartbeat", "heartbeet"), seals), 422, "batch_refused", "hash"},
		"two records swapped":         {body(1, [][]byte{records[0], records[2], records[1], records[3], records[4]}, seals), 422, "batch_refused", "link"},
		"one record dropped":          {body(1, [][]byte{records[0], records[1], records[3], records[4]}, seals), 422, "batch_refused", "link"},
		"a seal of other keys":        {body(1, records, [][]byte{signedSeal(t, others, deviceOne, run, head, 5)}), 422, "batch_refused", "seal"},
		"only the ECDSA signature":    {body(1, records, [][]byte{signedSeal(t, d.Signers[1:], deviceOne, run, head, 5)}), 422, "batch_refused", "seal"},
		"a seal of another device":    {body(1, records, [][]byte{signedSeal(t, d.Signers, deviceTwo, run, head, 5)}), 422, "batch_refused", "seal"},
		"a seal of another run":       {body(1, records, [][]byte{signedSeal(t, d.Signers, deviceOne, "run_01JABCDEFGHJKMNPQRSTVWXYZ0", head, 5)}), 422, "batch_refused", "seal"},
		"no seal":                     {body(1, records, nil), 422, "batch_refused", "seal"},
		"the installation log":        {apitest.Body(deviceOne, "install", 1, records, seals), 422, "batch_refused", "schema"},
		"no line feed at the end":     {bytes.TrimSuffix(body(1, records, seals), []byte{'\n'}), 422, "batch_refused", "form"},
		"8 MiB and one byte":          {append(body(1, records, seals), bytes.Repeat([]byte{'\n'}, 8<<20)...), 413, "batch_too_large", nil},
		"a line of 16 MiB":            {body(1, [][]byte{bytes.Repeat([]byte{'a'}, 16<<20)}, seals), 413, "batch_too_large", nil},
		"17 seals":                    {body(1, records, slicesRepeat(seals[len(seals)-1], 17)), 413, "batch_too_large", nil},
		"a seal of 70,000 bytes":      {body(1, records, [][]byte{bytes.Repeat([]byte{7}, 70000)}), 413, "batch_too_large", nil},
		"a record of 32,769 bytes":    {body(1, [][]byte{bytes.Repeat([]byte{'a'}, 32769)}, seals), 413, "batch_too_large", nil},
		"a sender that is not there":  {apitest.Body(deviceTwo, run, 1, records, seals), 404, "sender_not_found", nil},
		"records beyond the next one": {d.Batch(t, run, 6, 8), 409, "stream_gap", nil},
	} {
		status, answer, _ := c.post(t, owner, c1.body)
		require.Equal(t, c1.status, status, "%s: %v", name, answer)
		require.Equal(t, c1.code, answer["code"], name)
		require.Equal(t, c1.reason, answer["reason"], name)
		require.NotContains(t, answer, "receipt", name)
	}
	status, answer, _ := c.post(t, owner, d.Batch(t, run, 6, 8))
	require.Equal(t, 409, status)
	require.Equal(t, map[string]any{"have": map[string]any{"seq": 0.0}}, answer["details"], "nothing is held yet")
	status, answer, _ = c.post(t, other, body(1, records, seals))
	require.Equal(t, 404, status, "the sender of another caller")
	require.Equal(t, "sender_not_found", answer["code"])
	require.Zero(t, c.stands(t, owner, deviceOne, run))
	require.Empty(t, s.segments(t, run))

	// Another content type is no batch.
	r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, c.url+batches, bytes.NewReader(body(1, records, seals)))
	require.NoError(t, err)
	r.Header.Set("Authorization", "Bearer "+owner)
	r.Header.Set("Content-Type", "application/json")
	plain, err := http.DefaultClient.Do(r)
	require.NoError(t, err)
	_ = plain.Body.Close()
	require.Equal(t, 400, plain.StatusCode)

	// The good batch is held, and then the gap names the head.
	status, answer, _ = c.post(t, owner, body(1, records, seals))
	require.Equal(t, 200, status, answer)
	status, _, _ = c.post(t, owner, apitest.Body(deviceOne, run, 7, records[:1], seals))
	require.Equal(t, 422, status, "the record is not the one of its number")
	status, answer, _ = c.post(t, owner, bytes.Replace(d.Batch(t, run, 6, 8), []byte(`"first":6`), []byte(`"first":7`), 1))
	require.Equal(t, 422, status, answer)
	require.Equal(t, "link", answer["reason"])
	// A stretch that begins after a hole: the records 7 and 8 without 6.
	d.Add(t, run, 1)
	require.EqualValues(t, 10, d.Seal(t, run))
	status, answer, _ = c.post(t, owner, d.Batch(t, run, 7, 10))
	require.Equal(t, 409, status, answer)
	require.Equal(t, "stream_gap", answer["code"])
	require.Equal(t, map[string]any{"have": map[string]any{"seq": 5.0, "hash": head.String()}}, answer["details"])
	// A stretch that says another record is before it than the one that is held.
	status, answer, _ = c.post(t, owner, d.Batch(t, run, 6, 10))
	require.Equal(t, 200, status, answer)
	require.EqualValues(t, 10, c.stands(t, owner, deviceOne, run))
}

func slicesRepeat(one []byte, n int) [][]byte {
	out := make([][]byte, n)
	for i := range out {
		out[i] = one
	}
	return out
}

// A sender that waits for its approval, and one that was retired, are refused, by every copy at once.
func TestBatches_PendingAndRetired(t *testing.T) {
	s := prepare(t).sending(t)
	one, two := s.copy(t), s.copy(t)
	owner, _, admin := s.tokens(t)
	d := one.device(t, owner, "", deviceOne, 1)
	run := d.NewRun(t)
	last := d.Seal(t, run)
	status, answer, _ := one.post(t, owner, d.Batch(t, run, 1, last))
	require.Equal(t, 409, status, answer)
	require.Equal(t, "sender_pending", answer["code"])

	status, is := one.call(t, "GET", "/vor/v1/ingest/senders/"+deviceOne, owner, nil)
	require.Equal(t, 200, status, is)
	id := is["id"].(string)
	status, _ = one.call(t, "POST", "/vor/v1/acts/senders/"+id+"/approve", admin, nil)
	require.Equal(t, 200, status)
	status, answer, _ = two.post(t, owner, d.Batch(t, run, 1, last))
	require.Equal(t, 200, status, answer)

	d.Add(t, run, 1)
	next := d.Seal(t, run)
	status, _ = one.call(t, "POST", "/vor/v1/acts/senders/"+id+"/retire", admin, map[string]any{"reason": "lost"})
	require.Equal(t, 200, status)
	// No wait between the retiring and the batches: both copies answer from the ledger.
	for name, c := range map[string]*sendingCopy{"the copy that retired it": one, "the other copy": two} {
		status, answer, _ = c.post(t, owner, d.Batch(t, run, last+1, next))
		require.Equal(t, 409, status, "%s: %v", name, answer)
		require.Equal(t, "sender_retired", answer["code"], name)
	}
	require.Len(t, s.segments(t, run), 1)
}

// With the object store stopped there is no receipt. When it is back the sender sends again, and every record is held once.
func TestBatches_TheStoreStops(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	owner, _, admin := s.tokens(t)
	d := c.device(t, owner, admin, deviceOne, 1)
	run := d.NewRun(t)
	d.Add(t, run, 20)
	last := d.Seal(t, run)

	c.objects.down.Store(true)
	for range 2 {
		status, answer, header := c.post(t, owner, d.Batch(t, run, 1, last))
		require.Equal(t, 503, status, answer)
		require.Equal(t, "store_unavailable", answer["code"])
		require.Equal(t, "30", header.Get("Retry-After"))
		require.NotContains(t, answer, "receipt")
	}
	require.Empty(t, s.segments(t, run))
	require.Zero(t, c.stands(t, owner, deviceOne, run))

	c.objects.down.Store(false)
	status, answer, _ := c.post(t, owner, d.Batch(t, run, 1, last))
	require.Equal(t, 200, status, answer)
	require.EqualValues(t, last, answer["accepted"])
	require.EqualValues(t, last, c.stands(t, owner, deviceOne, run))
	entries := s.segments(t, run)
	require.Len(t, entries, 1)
	first, _ := entries[0].Get("first").Whole()
	upto, _ := entries[0].Get("last").Whole()
	require.Equal(t, []int64{1, last}, []int64{first, upto})
	require.Zero(t, c.service.Orphans())
}

// Two copies that take the same stretch at once end with one entry. The object of the other is counted as an orphan.
func TestBatches_TwoCopiesAtOnce(t *testing.T) {
	s := prepare(t).sending(t)
	owner, _, admin := s.tokens(t)
	first := s.copy(t)
	d := first.device(t, owner, admin, deviceOne, 1)
	first.stop()
	s.meet = &meeting{at: make(chan struct{})}
	one, two := s.copy(t), s.copy(t)
	run := d.NewRun(t)
	d.Add(t, run, 10)
	last := d.Seal(t, run)
	body := d.Batch(t, run, 1, last)

	statuses := make([]int, 2)
	answers := make([]map[string]any, 2)
	var both sync.WaitGroup
	for i, c := range []*sendingCopy{one, two} {
		both.Go(func() { statuses[i], answers[i], _ = c.post(t, owner, body) })
	}
	both.Wait()
	won := 0
	if statuses[0] != 200 {
		won = 1
	}
	require.Equal(t, 200, statuses[won], answers[won])
	require.Equal(t, 503, statuses[1-won], answers[1-won])
	require.Equal(t, "store_unavailable", answers[1-won]["code"], "the stretch is held already: a later version answers it as a repeat")
	require.NotContains(t, answers[1-won], "receipt")
	require.Len(t, s.segments(t, run), 1)
	require.EqualValues(t, last, one.stands(t, owner, deviceOne, run))
	require.EqualValues(t, last, two.stands(t, owner, deviceOne, run))
	require.GreaterOrEqual(t, one.service.Orphans()+two.service.Orphans(), 1.0)
	require.Contains(t, s.log.String(), "ingest.segment_orphaned")
}
