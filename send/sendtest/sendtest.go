// Package sendtest has a small Vör for the tests of programs that send.
//
//	v := sendtest.New(t)
//	s, err := send.Open(t.TempDir(), v.URL, send.Token(sendtest.Token), send.Options{ReceiptKeys: v.IDs()})
//
// It enrols a sender and approves it at once, takes batches by the rules of the real one and signs receipts.
package sendtest

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/domain"
)

// Token is the credential that the small Vör takes.
const Token = "token"

// Vor is the small Vör. Its fields are for the test that changes or reads them: it holds the lock for that.
type Vor struct {
	sync.Mutex
	URL string
	// Audience is the public address of the installation, when a sender is told another one than URL.
	Audience string

	// Sender are the keys of the one sender. Enrolment sets them.
	Sender record.Keys
	// Records holds what was taken, by stream.
	Records map[string][][]byte
	// Batches counts the batches that came, and Most is how many records one may have.
	Batches, Most int
	// Answer, when it is there, answers a batch in the place of the rules. False: the rules go on.
	Answer func(w http.ResponseWriter) bool
	// Lose takes the batch and breaks the connection in the place of an answer.
	Lose bool
	// Bend changes an answer that the rules made.
	Bend func(map[string]any)

	t      testing.TB
	keys   []record.Signer
	device string
	blocks int
}

// New starts a small Vör that ends with the test.
func New(t testing.TB) *Vor {
	t.Helper()
	v := &Vor{t: t, Records: map[string][][]byte{}, Most: 5000}
	for _, alg := range []string{record.AlgMLDSA87, record.AlgECDSAP384} {
		size := map[string]int{record.AlgMLDSA87: 32, record.AlgECDSAP384: 48}[alg]
		k, err := record.NewSigner(alg, bytes.Repeat([]byte{9}, size))
		if err != nil {
			t.Fatal(err)
		}
		v.keys = append(v.keys, k)
	}
	web := httptest.NewServer(v)
	t.Cleanup(web.Close)
	v.URL, v.Audience = web.URL, web.URL
	return v
}

// Away makes Vör refuse every batch, or take them again.
func (v *Vor) Away(away bool) {
	v.Lock()
	defer v.Unlock()
	v.Answer = nil
	if away {
		v.Answer = func(w http.ResponseWriter) bool { Refuse(w, 503, "store_unavailable", nil); return true }
	}
}

// IDs are the ids of the keys that sign the receipts.
func (v *Vor) IDs() []string { return []string{v.keys[0].Public().ID(), v.keys[1].Public().ID()} }

// Refuse answers as Vör does when it refuses.
func Refuse(w http.ResponseWriter, status int, code string, details map[string]any) {
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": code, "message": "no", "details": details}})
}

func (v *Vor) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	v.Lock()
	defer v.Unlock()
	if r.Header.Get("Authorization") != "Bearer "+Token && r.URL.Path != "/vor/v1/keys" {
		Refuse(w, 401, "unauthenticated", nil)
		return
	}
	body, _ := io.ReadAll(r.Body)
	switch {
	case r.URL.Path == "/vor/v1/keys":
		var all []map[string]any
		for _, k := range v.keys {
			all = append(all, map[string]any{"alg": k.Public().Algorithm(), "public_key": k.Public().Raw()})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": all})
	case strings.HasSuffix(r.URL.Path, "/heads"):
		var in struct{ Streams []string }
		_ = json.Unmarshal(body, &in)
		var out []map[string]any
		for _, s := range in.Streams {
			out = append(out, v.head(s))
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"streams": out})
	case r.URL.Path == "/vor/v1/ingest/challenges":
		_ = json.NewEncoder(w).Encode(map[string]string{"nonce": base64.StdEncoding.EncodeToString(make([]byte, domain.NonceBytes))})
	case r.URL.Path == "/vor/v1/ingest/senders":
		v.enrol(w, body)
	case r.URL.Path == "/vor/v1/ingest/senders/"+v.device:
		_ = json.NewEncoder(w).Encode(map[string]string{"id": v.device, "state": "active", "sort": "service"})
	case strings.HasPrefix(r.URL.Path, "/vor/v1/ingest/senders/"):
		Refuse(w, 404, "sender_not_found", nil)
	case r.URL.Path == "/vor/v1/ingest/batches":
		v.batch(w, body)
	default:
		Refuse(w, 404, "not_found", nil)
	}
}

func (v *Vor) enrol(w http.ResponseWriter, body []byte) {
	var in struct{ Statement []byte }
	require.NoError(v.t, json.Unmarshal(body, &in))
	is, err := domain.ReadStatement(in.Statement, v.Audience)
	if err != nil {
		Refuse(w, 400, "invalid_request", nil)
		return
	}
	var keys []record.PublicKey
	for _, k := range is.Keys {
		public, err := record.NewPublicKey(k.Alg, k.Public)
		require.NoError(v.t, err)
		keys = append(keys, public)
	}
	v.device, v.Sender = is.DeviceID, record.KeysOf(keys...)
	_ = json.NewEncoder(w).Encode(map[string]string{"id": v.device, "state": "active", "sort": "service"})
}

func (v *Vor) head(stream string) map[string]any {
	n := len(v.Records[stream])
	out := map[string]any{"stream": stream, "seq": n, "waiting": 0}
	if n > 0 {
		out["hash"] = record.HashOf(v.Records[stream][n-1]).String()
	}
	return out
}

func (v *Vor) batch(w http.ResponseWriter, body []byte) {
	v.Batches++
	if v.Answer != nil && v.Answer(w) {
		return
	}
	lines := bytes.Split(bytes.TrimSuffix(body, []byte("\n")), []byte("\n"))
	var h struct {
		Device  string `json:"device_id"`
		Stream  string `json:"stream"`
		First   int    `json:"first"`
		Records int    `json:"records"`
	}
	require.NoError(v.t, json.Unmarshal(lines[0], &h))
	if h.Records > v.Most {
		Refuse(w, 413, "batch_too_large", nil)
		return
	}
	held := v.Records[h.Stream]
	if h.First > len(held)+1 {
		Refuse(w, 409, "stream_gap", map[string]any{"have": v.head(h.Stream)})
		return
	}
	before := ""
	if h.First > 1 {
		before = record.HashOf(held[h.First-2]).String()
	}
	for i, line := range lines[1 : 1+h.Records] {
		hash, err := record.Envelope{Schema: record.SchemaService, Sender: h.Device, Stream: h.Stream, Sequence: int64(h.First + i), Prev: before}.Check(line, nil)
		if err != nil || h.First+i <= len(held) && !bytes.Equal(line, held[h.First+i-1]) {
			Refuse(w, 409, "stream_fork", map[string]any{"seq": h.First + i})
			return
		}
		before = hash.String()
		if h.First+i > len(held) {
			held = append(held, line)
		}
	}
	var seal struct{ Bytes []byte }
	require.NoError(v.t, json.Unmarshal(lines[1+h.Records], &seal))
	is, err := record.OpenSeal(seal.Bytes, record.PolicyHybrid, v.Sender)
	require.NoError(v.t, err)
	require.Equal(v.t, before, is.Head.String())
	require.EqualValues(v.t, h.First+h.Records-1, is.Seq)
	v.Records[h.Stream] = held
	if v.Lose {
		panic(http.ErrAbortHandler)
	}
	v.blocks++
	head := v.head(h.Stream)
	entry := fmt.Sprintf(`{"device_id":"%s","head":"%s","kind":"segment","last":%d,"stream":"%s"}`, h.Device, head["hash"], head["seq"], h.Stream)
	hash := record.HashOf([]byte(entry))
	signed, err := record.Sign(record.PrefixReceipt, record.ObjectValue(record.Field("schema", record.TextValue("vor-receipt/v1")), record.Field("entries", record.TextValue(record.HashOf(hash[:]).String())),
		record.Field("n", record.WholeValue(int64(v.blocks)))), v.keys...)
	require.NoError(v.t, err)
	out := map[string]any{"held": head, "receipt": map[string]any{"header": base64.StdEncoding.EncodeToString(signed),
		"entry_hashes": []string{hash.String()}, "entries": []string{entry}}}
	if v.Bend != nil {
		v.Bend(out)
	}
	_ = json.NewEncoder(w).Encode(out)
}

// Actions gives what is held of every stream, in order, and that no stream has a gap.
func (v *Vor) Actions() (out []string) {
	v.Lock()
	defer v.Unlock()
	streams := make([]string, 0, len(v.Records))
	for s := range v.Records {
		streams = append(streams, s)
	}
	slices.Sort(streams)
	for _, s := range streams {
		for _, line := range v.Records[s] {
			r, err := record.Read(line)
			require.NoError(v.t, err)
			text, _ := r.Get("action").Text()
			out = append(out, text)
		}
	}
	return out
}
