package send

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
)

// vor is a small Vör: it takes batches by the rules of the real one and signs receipts. The tests in internal/app use the
// real one.
type vor struct {
	t    *testing.T
	web  *httptest.Server
	keys []record.Signer

	mu      sync.Mutex
	sender  record.Keys
	records map[string][][]byte
	blocks  int
	batches int
	// answer, when it is there, answers a batch in the place of the rules. False: the rules go on.
	answer func(w http.ResponseWriter) bool
	// lose takes the batch and breaks the connection in the place of an answer.
	lose bool
	// bend changes an answer that the rules made.
	bend func(map[string]any)
	most int
}

func newVor(t *testing.T) *vor {
	v := &vor{t: t, records: map[string][][]byte{}, most: 5000}
	for _, alg := range []string{record.AlgMLDSA87, record.AlgECDSAP384} {
		size := map[string]int{record.AlgMLDSA87: 32, record.AlgECDSAP384: 48}[alg]
		k, err := record.NewSigner(alg, bytes.Repeat([]byte{9}, size))
		require.NoError(t, err)
		v.keys = append(v.keys, k)
	}
	v.web = httptest.NewServer(v)
	t.Cleanup(v.web.Close)
	return v
}

func (v *vor) ids() []string { return []string{v.keys[0].Public().ID(), v.keys[1].Public().ID()} }

func refuse(w http.ResponseWriter, status int, code string, details map[string]any) {
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": code, "message": "no", "details": details}})
}

func (v *vor) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if r.Header.Get("Authorization") != "Bearer token" && r.URL.Path != "/vor/v1/keys" {
		refuse(w, 401, "unauthenticated", nil)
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
	case r.URL.Path == "/vor/v1/ingest/batches":
		v.batch(w, body)
	default:
		refuse(w, 404, "not_found", nil)
	}
}

func (v *vor) head(stream string) map[string]any {
	n := len(v.records[stream])
	out := map[string]any{"stream": stream, "seq": n, "waiting": 0}
	if n > 0 {
		out["hash"] = record.HashOf(v.records[stream][n-1]).String()
	}
	return out
}

func (v *vor) batch(w http.ResponseWriter, body []byte) {
	v.batches++
	if v.answer != nil && v.answer(w) {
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
	if h.Records > v.most {
		refuse(w, 413, "batch_too_large", nil)
		return
	}
	held := v.records[h.Stream]
	if h.First > len(held)+1 {
		refuse(w, 409, "stream_gap", map[string]any{"have": v.head(h.Stream)})
		return
	}
	before := ""
	if h.First > 1 {
		before = record.HashOf(held[h.First-2]).String()
	}
	for i, line := range lines[1 : 1+h.Records] {
		hash, err := record.Envelope{Schema: record.SchemaService, Sender: h.Device, Stream: h.Stream, Sequence: int64(h.First + i), Prev: before}.Check(line, nil)
		if err != nil || h.First+i <= len(held) && !bytes.Equal(line, held[h.First+i-1]) {
			refuse(w, 409, "stream_fork", map[string]any{"seq": h.First + i})
			return
		}
		before = hash.String()
		if h.First+i > len(held) {
			held = append(held, line)
		}
	}
	var seal struct{ Bytes []byte }
	require.NoError(v.t, json.Unmarshal(lines[1+h.Records], &seal))
	is, err := record.OpenSeal(seal.Bytes, record.PolicyHybrid, v.sender)
	require.NoError(v.t, err)
	require.Equal(v.t, before, is.Head.String())
	require.EqualValues(v.t, h.First+h.Records-1, is.Seq)
	v.records[h.Stream] = held
	if v.lose {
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
	if v.bend != nil {
		v.bend(out)
	}
	_ = json.NewEncoder(w).Encode(out)
}

// actions gives what is held of every stream, in order, and that no stream has a gap.
func (v *vor) actions() (out []string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	streams := make([]string, 0, len(v.records))
	for s := range v.records {
		streams = append(streams, s)
	}
	slices.Sort(streams)
	for _, s := range streams {
		for _, line := range v.records[s] {
			r, err := record.Read(line)
			require.NoError(v.t, err)
			text, _ := r.Get("action").Text()
			out = append(out, text)
		}
	}
	return out
}
