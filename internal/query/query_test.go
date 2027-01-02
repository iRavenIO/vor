package query

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/vor/internal/domain"
	_ "github.com/iRavenIO/vor/internal/ingest" // the codes of the write side, which the read side answers too
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/segment"
)

func init() {
	authz.RegisterRole("reader", "vor.senders.read", "vor.records.read", "vor.ledger.read")
	authz.RegisterRole("admin", "vor.senders.read", "vor.records.read", "vor.ledger.read", "vor.content.read", "vor.export")
	authz.RegisterRole("carrier", "vor.export")
	authz.RegisterRole("auditor", "vor.senders.read", "vor.records.read", "vor.ledger.read", "vor.evidence.read")
	authz.RegisterGrant("auditor", "vor.content.read", "vor.identity.read")
}

var errAway = errors.New("the store does not answer")

const (
	deviceOne = "0192f0c4-0000-7000-8000-000000000001"
	deviceTwo = "0192f0c4-0000-7000-8000-000000000002"
	run       = "run_01JABCDEFGHJKMNPQRSTVWXYZ0"
	at        = int64(1_800_000_000_000_000)
)

// held is every store of the read side, in memory.
type held struct {
	senders   []domain.Listed
	streams   []domain.StreamHead
	records   map[string][]domain.Held
	stretches map[string][]domain.Stretch
	segments  map[string]segment.Content
	blocks    []*ledger.Block
	mark      int64
	// The stores that do not answer.
	noTables, noIndex, noObjects bool
	read                         []string
	// badBlock is a block that does not open, and damaged an object that does not.
	badBlock int64
	damaged  string
	keyGone  string
	// ended are the tombstones, by the device and the stream.
	ended    map[string][]domain.Deletion
	endedErr error
	holds    []domain.Hold
	classes  []domain.ClassChange
	// notes are the commands that somebody is about to read. deaf: nobody takes them. noQueue: they cannot be sent.
	notes         []domain.AccessNote
	deaf, noQueue bool
	accesses      []domain.AccessAt
	reviews       []domain.Review
	covering      [][2]int64
	covered       [4]any
	asked         domain.AccessAsked
}

// PublishAs takes the command of a read and writes its entry, as the program that writes the ledger does.
func (h *held) PublishAs(_ context.Context, subject, id string, _ queue.Actor, data any) error {
	note := data.(domain.AccessNote)
	if h.noQueue || subject != domain.NoteCommand || id != "vor-note-"+note.ID {
		return errAway
	}
	h.notes = append(h.notes, note)
	if !h.deaf {
		h.write(note.ID, record.Field("what", record.TextValue(note.What)))
	}
	return nil
}

// write adds a block with an entry access.
func (h *held) write(id string, more ...record.Member) domain.AccessAt {
	n := int64(len(h.blocks) + 1)
	value := record.ObjectValue(append([]record.Member{record.Field("id", record.TextValue(id))}, more...)...)
	h.blocks = append(h.blocks, &ledger.Block{Header: ledger.Header{N: n, At: at}, Entries: []ledger.Entry{{Kind: "idle"}, {Kind: ledger.KindAccess, Value: value}}})
	return domain.AccessAt{ID: id, Block: n, Place: 1}
}

func (h *held) Accesses(_ context.Context, asked domain.AccessAsked) ([]domain.AccessAt, error) {
	h.asked = asked
	if h.noIndex {
		return nil, errAway
	}
	return h.accesses[:min(len(h.accesses), asked.Limit)], nil
}

func (h *held) List(_ context.Context, state, owner, after string, limit int) (out []domain.Listed, err error) {
	if h.noTables {
		return nil, errAway
	}
	for _, is := range h.senders {
		if (state == "" || is.State == state) && (owner == "" || is.Owner == owner) && is.ID > after && len(out) < limit {
			out = append(out, is)
		}
	}
	return out, nil
}

// Of gives the tombstones of a stream that a test put there.
func (h *held) Of(_ context.Context, device, stream string) ([]domain.Deletion, error) {
	return h.ended[device+"/"+stream], h.endedErr
}

func (h *held) Changes(context.Context) ([]domain.ClassChange, error) {
	if h.noTables {
		return nil, errAway
	}
	return h.classes, nil
}

func (h *held) Holds(_ context.Context, standing bool, after string, limit int) (out []domain.Hold, err error) {
	if h.noTables {
		return nil, errAway
	}
	for _, is := range h.holds {
		if is.ID > after && (!standing || is.Released.Block == 0) && len(out) < limit {
			out = append(out, is)
		}
	}
	return out, nil
}

func (h *held) One(_ context.Context, id string) (domain.Listed, bool, error) {
	if h.noTables {
		return domain.Listed{}, false, errAway
	}
	for _, is := range h.senders {
		if is.ID == id {
			return is, true, nil
		}
	}
	return domain.Listed{}, false, nil
}

func (h *held) IDs(_ context.Context, devices []string) (map[string]string, error) {
	out := map[string]string{}
	for _, is := range h.senders {
		out[is.DeviceID] = is.ID
	}
	return out, nil
}

func (h *held) Streams(_ context.Context, device, state string, from, to int64, afterDevice, afterStream string, limit int) (out []domain.Stream, err error) {
	if h.noIndex {
		return nil, errAway
	}
	for _, is := range h.streams {
		after := is.Device > afterDevice || (is.Device == afterDevice && is.ID > afterStream)
		if (device == "" || is.Device == device) && (state == "" || is.State == state) && (from == 0 || is.Last >= from) &&
			(to == 0 || is.First <= to) && after && len(out) < limit {
			out = append(out, is.Stream)
		}
	}
	return out, nil
}

func (h *held) Stream(_ context.Context, device, stream string) (domain.StreamHead, bool, error) {
	if h.noIndex {
		return domain.StreamHead{}, false, errAway
	}
	for _, is := range h.streams {
		if is.Device == device && is.ID == stream {
			return is, true, nil
		}
	}
	return domain.StreamHead{}, false, nil
}

func (h *held) Records(_ context.Context, device, stream string, from int64, kind string, limit int) (out []domain.Held, err error) {
	if h.noIndex {
		return nil, errAway
	}
	for _, is := range h.records[device+" "+stream] {
		if is.Seq >= from && (kind == "" || is.Kind == kind) && len(out) < limit {
			out = append(out, is)
		}
	}
	return out, nil
}

func (h *held) Stretches(_ context.Context, device, stream string, first, last int64) (out []domain.Stretch, err error) {
	if h.noIndex {
		return nil, errAway
	}
	for _, is := range h.stretches[device+" "+stream] {
		if is.Last >= first && is.First <= last {
			out = append(out, is)
		}
	}
	return out, nil
}

func (h *held) Counts(_ context.Context, device string) (out domain.Counts, err error) {
	if h.noIndex {
		return out, errAway
	}
	for _, is := range h.streams {
		if is.Device == device {
			out.Streams, out.Records = out.Streams+1, out.Records+is.Records
		}
	}
	for _, is := range h.records[device+" "+run] {
		out.Last = max(out.Last, is.Received)
	}
	return out, nil
}

func (h *held) Read(_ context.Context, s segment.Stream, object, key string) (segment.Content, error) {
	c, ok := h.segments[s.Owner+" "+s.Device+" "+s.ID+" "+object+" "+key]
	if h.noObjects || !ok {
		return c, errAway
	}
	if object == h.damaged {
		return c, segment.ErrDamaged
	}
	if object == h.keyGone {
		return c, segment.ErrKeyGone
	}
	h.read = append(h.read, object)
	return c, nil
}

func (h *held) Blocks(_ context.Context, n int64, each func(b *ledger.Block) error) error {
	if h.noObjects {
		return errAway
	}
	for _, b := range h.blocks {
		if b.N > n {
			if err := each(b); err != nil {
				return err
			}
		}
	}
	return nil
}

func (h *held) Block(_ context.Context, n int64) (*ledger.Block, error) {
	if h.noObjects {
		return nil, errAway
	}
	for _, b := range h.blocks {
		if b.N == n && n != h.badBlock {
			return b, nil
		}
	}
	return nil, ledger.ErrBehind
}

func (h *held) Mark(context.Context) (domain.Mark, bool, error) {
	if h.noTables {
		return domain.Mark{}, false, errAway
	}
	return domain.Mark{N: h.mark}, h.mark > 0, nil
}

// world is a service over held stores, behind the router, with a token for each kind of caller.
type world struct {
	t                    *testing.T
	h                    *held
	url                  string
	reader, admin, guest string
	service              *Service
	issuer               *testkit.Issuer
	anna, ben            domain.Listed
	lines                [][]byte
}

func newWorld(t *testing.T) *world {
	clock := testkit.Clock(time.UnixMicro(at))
	cache := testkit.Cache(clock)
	issuer := testkit.NewIssuer(t, cache, clock)
	w := &world{t: t, h: &held{records: map[string][]domain.Held{}, stretches: map[string][]domain.Stretch{}, segments: map[string]segment.Content{}}}
	service := &Service{Senders: w.h, Index: w.h, Segments: w.h, Chain: w.h, Marks: w.h, Deletions: w.h, Holds: w.h, Classes: w.h, Clock: clock,
		Accesses: w.h, Reviews: reviewed{w.h}, Commands: w.h, Sessions: cache, TraceWithin: 100 * time.Millisecond}
	w.service = service
	rt := authz.NewRouter(authz.Deps{Limits: httpx.Limits{Product: "vor", Cache: cache, Clock: clock, Proxies: 1}, BaseURL: issuer.Base,
		InstallState: func(context.Context) (string, error) { return "installed", nil }, Verifier: issuer.Verifier()})
	Register(rt, func() *Service { return service })
	server := httptest.NewServer(rt.Public())
	t.Cleanup(server.Close)
	w.url = server.URL
	w.reader, w.admin = issuer.Token(t, map[string]any{"role": "reader"}), issuer.Token(t, map[string]any{"role": "admin"})
	w.guest, w.issuer = issuer.Token(t, nil), issuer

	// Two senders. The first has a run of five records in two segments, and an installation log.
	key := func(alg string) domain.SenderKey {
		return domain.SenderKey{Alg: alg, ID: "sha384:" + alg, Public: []byte("public " + alg), From: 2}
	}
	w.anna = domain.Listed{Label: "The laptop of Anna", Sender: domain.Sender{ID: "snd_" + ids.New("snd")[4:], DeviceID: deviceOne, Owner: ids.New("vp"),
		Sort: "device", State: domain.SenderActive, Class: "default", Block: 2, Keys: []domain.SenderKey{key("ecdsa-p384-sha384"), key("ml-dsa-87")}}}
	w.ben = domain.Listed{Label: "A service", Sender: domain.Sender{ID: "snd_" + ids.New("snd")[4:], DeviceID: deviceTwo, Owner: ids.New("vp"),
		Sort: "service", State: domain.SenderPending, Block: 3}}
	w.h.senders = []domain.Listed{w.anna, w.ben}
	sort.Slice(w.h.senders, func(i, j int) bool { return w.h.senders[i].ID < w.h.senders[j].ID })
	var rows []domain.Held
	for seq := int64(1); seq <= 5; seq++ {
		line := []byte(fmt.Sprintf(`{"kind":"%s","seq":%d,"text":"what the agent did, with \u00e9 and a tab\t"}`, []string{"net", "file"}[seq%2], seq))
		hash := record.HashOf(line)
		block := int64(4)
		if seq > 3 {
			block = 5
		}
		rows = append(rows, domain.Held{Seq: seq, Hash16: [16]byte(hash[:16]), Ts: at + seq, Received: at + 1000*block, Kind: []string{"net", "file"}[seq%2],
			Origin: "host.gateway", Outcome: "ok", Block: block})
		w.lines = append(w.lines, line)
	}
	rows[0].Ts = 0
	w.h.records[deviceOne+" "+run] = rows
	w.h.stretches[deviceOne+" "+run] = []domain.Stretch{{First: 1, Last: 3, Object: "seg/a", Key: "key/a"}, {First: 4, Last: 5, Object: "seg/b", Key: "key/a"}}
	folder := w.anna.Owner + " " + deviceOne + " " + run + " "
	w.h.segments[folder+"seg/a key/a"] = segment.Content{First: 1, Last: 3, Records: w.lines[:3]}
	w.h.segments[folder+"seg/b key/a"] = segment.Content{First: 4, Last: 5, Records: w.lines[3:]}
	head := record.HashOf(w.lines[4])
	w.h.streams = []domain.StreamHead{
		{Stream: domain.Stream{Device: deviceOne, ID: record.StreamInstall, Seq: 2, Records: 2, State: domain.StreamOpen}, Seals: 1, SealSeq: 2, Block: 3},
		{Stream: domain.Stream{Device: deviceOne, ID: run, First: at + 2, Last: at + 5, Seq: 5, Records: 5, State: domain.StreamOpen},
			Head: head.String(), Block: 5, Seals: 2, SealSeq: 5, SealTs: at + 6},
	}
	for n := int64(1); n <= 5; n++ {
		line := []byte(fmt.Sprintf(`{"kind":"segment","n":%d}`, n))
		w.h.blocks = append(w.h.blocks, &ledger.Block{Header: ledger.Header{N: n, At: at + 1000*n}, Hash: record.HashOf([]byte{byte(n)}),
			Signed: []byte(fmt.Sprintf("the signed header of block %d", n)), Entries: []ledger.Entry{{Kind: "segment", Line: line, Hash: record.HashOf(line)}}})
	}
	w.h.mark = 4
	return w
}

// get asks a route and gives the status, the body and the code of an error.
func (w *world) get(token, path string) (int, map[string]any, string) {
	w.t.Helper()
	return w.call(http.MethodGet, token, path)
}

// call asks a route with a method and gives the status, the body and the code of an error.
func (w *world) call(method, token, path string) (int, map[string]any, string) {
	w.t.Helper()
	return w.send(method, token, path, "")
}

// send asks a route with a body.
func (w *world) send(method, token, path, sent string) (int, map[string]any, string) {
	w.t.Helper()
	var content io.Reader
	if sent != "" {
		content = strings.NewReader(sent)
	}
	r, err := http.NewRequestWithContext(w.t.Context(), method, w.url+path, content)
	require.NoError(w.t, err)
	r.Header.Set("Authorization", "Bearer "+token)
	answer, err := http.DefaultClient.Do(r)
	require.NoError(w.t, err)
	defer func() { _ = answer.Body.Close() }()
	body, err := io.ReadAll(answer.Body)
	require.NoError(w.t, err)
	out := map[string]any{}
	require.NoError(w.t, json.Unmarshal(body, &out), string(body))
	code := ""
	if fault, ok := out["error"].(map[string]any); ok {
		code, _ = fault["code"].(string)
		if details, ok := fault["details"].(map[string]any); ok {
			out = details
		}
	}
	return answer.StatusCode, out, code
}

// routes are one address of each read route.
func (w *world) routes() []string {
	stream := "/vor/v1/senders/" + w.anna.ID + "/streams/" + run
	return []string{"/vor/v1/senders", "/vor/v1/senders/" + w.anna.ID, "/vor/v1/streams", stream, stream + "/records", "/vor/v1/ledger/head",
		"/vor/v1/ledger/blocks"}
}

func TestEveryRoute_AsksForItsPermission(t *testing.T) {
	w := newWorld(t)
	for _, path := range w.routes() {
		status, _, code := w.get(w.guest, path)
		require.Equal(t, [2]any{403, "forbidden"}, [2]any{status, code}, path)
		status, _, code = w.get("no token", path)
		require.Equal(t, 401, status, path+" "+code)
		status, answer, _ := w.get(w.reader, path)
		require.Equal(t, 200, status, "%s %v", path, answer)
		// A name that the route does not know is no part of the request.
		status, answer, code = w.get(w.reader, path+"?verbose=true")
		require.Equal(t, [2]any{400, "invalid_request"}, [2]any{status, code}, path)
		require.Equal(t, "verbose", answer["field"])
	}
}

func TestSenders(t *testing.T) {
	w := newWorld(t)
	status, answer, _ := w.get(w.reader, "/vor/v1/senders")
	require.Equal(t, 200, status)
	list := answer["senders"].([]any)
	require.Len(t, list, 2)
	require.NotContains(t, answer, "next_cursor")
	shown := map[string]map[string]any{}
	for _, one := range list {
		shown[one.(map[string]any)["id"].(string)] = one.(map[string]any)
	}
	require.Equal(t, map[string]any{"id": w.anna.ID, "device_id": deviceOne, "sort": "device", "state": "active", "owner": w.anna.Owner,
		"label": "The laptop of Anna", "key_ids": []any{"sha384:ecdsa-p384-sha384", "sha384:ml-dsa-87"}, "enrolled_block": 2.0, "class": "default"}, shown[w.anna.ID])
	require.Equal(t, []any{}, shown[w.ben.ID]["key_ids"])

	// Pages, and what narrows the list.
	status, answer, _ = w.get(w.reader, "/vor/v1/senders?limit=1")
	require.Equal(t, 200, status)
	require.Len(t, answer["senders"], 1)
	first := answer["senders"].([]any)[0].(map[string]any)["id"]
	status, answer, _ = w.get(w.reader, "/vor/v1/senders?limit=1&cursor="+answer["next_cursor"].(string))
	require.Equal(t, 200, status)
	require.Len(t, answer["senders"], 1)
	require.NotEqual(t, first, answer["senders"].([]any)[0].(map[string]any)["id"])
	require.NotContains(t, answer, "next_cursor")
	for query, want := range map[string]string{"state=pending": w.ben.ID, "state=active": w.anna.ID, "owner=" + w.anna.Owner: w.anna.ID,
		"owner=" + w.ben.Owner + "&state=pending": w.ben.ID} {
		status, answer, _ = w.get(w.reader, "/vor/v1/senders?"+query)
		require.Equal(t, 200, status, query)
		require.Len(t, answer["senders"], 1, query)
		require.Equal(t, want, answer["senders"].([]any)[0].(map[string]any)["id"], query)
	}
	status, answer, _ = w.get(w.reader, "/vor/v1/senders?state=retired")
	require.Equal(t, 200, status)
	require.Equal(t, []any{}, answer["senders"])
	for query, field := range map[string]string{"state=gone": "state", "owner=anna": "owner", "limit=0": "limit", "limit=201": "limit", "cursor=x": "cursor",
		"state=active&state=pending": "state"} {
		status, answer, code := w.get(w.reader, "/vor/v1/senders?"+query)
		require.Equal(t, [2]any{400, "invalid_request"}, [2]any{status, code}, query)
		require.Equal(t, field, answer["field"], query)
	}

	// One sender, with its keys and what it has sent.
	status, answer, _ = w.get(w.reader, "/vor/v1/senders/"+w.anna.ID)
	require.Equal(t, 200, status)
	require.Equal(t, []any{
		map[string]any{"alg": "ecdsa-p384-sha384", "key_id": "sha384:ecdsa-p384-sha384", "public_key": base64.StdEncoding.EncodeToString([]byte("public ecdsa-p384-sha384")), "from_block": 2.0},
		map[string]any{"alg": "ml-dsa-87", "key_id": "sha384:ml-dsa-87", "public_key": base64.StdEncoding.EncodeToString([]byte("public ml-dsa-87")), "from_block": 2.0},
	}, answer["keys"])
	require.Equal(t, [2]any{2.0, 7.0}, [2]any{answer["streams"], answer["records"]})
	require.Equal(t, "2027-01-15T08:00:00.005Z", answer["last_receipt_at"])
	require.Equal(t, "The laptop of Anna", answer["label"])
	status, answer, _ = w.get(w.reader, "/vor/v1/senders/"+w.ben.ID)
	require.Equal(t, 200, status)
	require.Equal(t, [2]any{0.0, 0.0}, [2]any{answer["streams"], answer["records"]})
	require.NotContains(t, answer, "last_receipt_at")
	for _, id := range []string{"snd_" + ids.New("snd")[4:], "anna", w.anna.Owner} {
		status, _, code := w.get(w.reader, "/vor/v1/senders/"+id)
		require.Equal(t, [2]any{404, "sender_not_found"}, [2]any{status, code}, id)
	}
}

func TestStreams(t *testing.T) {
	w := newWorld(t)
	status, answer, _ := w.get(w.reader, "/vor/v1/streams")
	require.Equal(t, 200, status)
	require.Equal(t, []any{
		map[string]any{"sender": w.anna.ID, "device_id": deviceOne, "stream": "install", "seq": 2.0, "records": 2.0, "state": "open"},
		map[string]any{"sender": w.anna.ID, "device_id": deviceOne, "stream": run, "seq": 5.0, "records": 5.0, "state": "open",
			"first_ts": "2027-01-15T08:00:00.000Z", "last_ts": "2027-01-15T08:00:00.000Z"},
	}, answer["streams"])
	status, answer, _ = w.get(w.reader, "/vor/v1/streams?limit=1")
	require.Equal(t, 200, status)
	require.Len(t, answer["streams"], 1)
	status, answer, _ = w.get(w.reader, "/vor/v1/streams?limit=1&cursor="+answer["next_cursor"].(string))
	require.Equal(t, 200, status)
	require.Equal(t, run, answer["streams"].([]any)[0].(map[string]any)["stream"])
	require.NotContains(t, answer, "next_cursor")
	for query, want := range map[string]int{"sender=" + w.anna.ID: 2, "sender=" + w.ben.ID: 0, "state=open": 2, "state=deleted": 0,
		"from=2027-01-15T08:00:00Z": 1, "to=2027-01-15T07:00:00Z": 1, "from=2027-01-15T09:00:00Z": 0,
		"from=2027-01-15T07:00:00Z&to=2027-01-15T09:00:01%2B01:00": 1} {
		status, answer, _ = w.get(w.reader, "/vor/v1/streams?"+query)
		require.Equal(t, 200, status, query)
		require.Len(t, answer["streams"], want, query)
	}
	for query, field := range map[string]string{"sender=anna": "sender", "state=Open": "state", "from=yesterday": "from", "to=1": "to",
		"from=2027-01-15T09:00:00Z&to=2027-01-15T08:00:00Z": "to", "limit=many": "limit", "cursor=%7B%7D": "cursor"} {
		status, answer, code := w.get(w.reader, "/vor/v1/streams?"+query)
		require.Equal(t, [2]any{400, "invalid_request"}, [2]any{status, code}, query)
		require.Equal(t, field, answer["field"], query)
	}
	status, _, code := w.get(w.reader, "/vor/v1/streams?sender=snd_"+ids.New("snd")[4:])
	require.Equal(t, [2]any{404, "sender_not_found"}, [2]any{status, code})

	// One stream.
	status, answer, _ = w.get(w.reader, "/vor/v1/senders/"+w.anna.ID+"/streams/"+run)
	require.Equal(t, 200, status)
	require.Equal(t, map[string]any{"sender": w.anna.ID, "device_id": deviceOne, "stream": run, "records": 5.0, "state": "open",
		"first_ts": "2027-01-15T08:00:00.000Z", "last_ts": "2027-01-15T08:00:00.000Z",
		"head":  map[string]any{"seq": 5.0, "hash": record.HashOf(w.lines[4]).String(), "block": 5.0},
		"seals": map[string]any{"held": 2.0, "newest_seq": 5.0, "newest_ts": "2027-01-15T08:00:00.000Z"}}, answer)
	status, answer, _ = w.get(w.reader, "/vor/v1/senders/"+w.anna.ID+"/streams/install")
	require.Equal(t, 200, status)
	require.Equal(t, map[string]any{"held": 1.0, "newest_seq": 2.0}, answer["seals"])
	for path, want := range map[string]string{
		"/vor/v1/senders/" + w.ben.ID + "/streams/" + run:                            "stream_not_found",
		"/vor/v1/senders/" + w.anna.ID + "/streams/run_01JABCDEFGHJKMNPQRSTVWXYZ1":   "stream_not_found",
		"/vor/v1/senders/" + w.anna.ID + "/streams/other":                            "stream_not_found",
		"/vor/v1/senders/snd_" + ids.New("snd")[4:] + "/streams/" + run:              "sender_not_found",
		"/vor/v1/senders/x/streams/" + run:                                           "sender_not_found",
		"/vor/v1/senders/" + w.ben.ID + "/streams/" + run + "/records":               "stream_not_found",
		"/vor/v1/senders/snd_" + ids.New("snd")[4:] + "/streams/" + run + "/records": "sender_not_found",
		"/vor/v1/senders/" + w.anna.ID + "/streams/other/records?content=true":       "stream_not_found",
	} {
		token := w.reader
		if want == "stream_not_found" {
			token = w.admin
		}
		status, _, code := w.get(token, path)
		require.Equal(t, [2]any{404, want}, [2]any{status, code}, path)
	}
	// A stream that a tombstone ended: nothing of it is given out, whoever asks.
	w.h.ended = map[string][]domain.Deletion{deviceOne + "/" + run: {{ID: "vdl_1", Device: deviceOne, Stream: run, First: 1, Last: 5}}}
	for _, path := range []string{"", "/records", "/records?content=true"} {
		status, _, code = w.get(w.admin, "/vor/v1/senders/"+w.anna.ID+"/streams/"+run+path)
		require.Equal(t, [2]any{410, "stream_deleted"}, [2]any{status, code}, path)
	}
	status, _, code = w.call("POST", w.admin, "/vor/v1/senders/"+w.anna.ID+"/streams/"+run+"/verify")
	require.Equal(t, [2]any{410, "stream_deleted"}, [2]any{status, code})
	status, _, _ = w.get(w.admin, "/vor/v1/senders/"+w.anna.ID+"/streams/install")
	require.Equal(t, 200, status, "another stream of the sender")
	// Only the first records ended: the rest is given out, and a check of the whole run is not.
	w.h.ended[deviceOne+"/"+run][0].Last = 3
	status, answer, _ = w.get(w.admin, "/vor/v1/senders/"+w.anna.ID+"/streams/"+run)
	require.Equal(t, [2]any{200, 3.0}, [2]any{status, answer["ended_through"]})
	status, answer, _ = w.get(w.admin, "/vor/v1/senders/"+w.anna.ID+"/streams/"+run+"/records")
	require.Equal(t, 200, status)
	require.Len(t, answer["records"], 2)
	require.Equal(t, 4.0, answer["records"].([]any)[0].(map[string]any)["seq"])
	status, _, code = w.call("POST", w.admin, "/vor/v1/senders/"+w.anna.ID+"/streams/"+run+"/verify")
	require.Equal(t, [2]any{410, "stream_deleted"}, [2]any{status, code})
	// Every record ended for its age: the stream goes on, and its route says why nothing is left.
	w.h.ended[deviceOne+"/"+run][0].Last, w.h.ended[deviceOne+"/"+run][0].Cause = 5, domain.CauseRetention
	status, answer, _ = w.get(w.admin, "/vor/v1/senders/"+w.anna.ID+"/streams/"+run)
	require.Equal(t, [4]any{200, 5.0, "retention", 6.0}, [4]any{status, answer["ended_through"], answer["ended_cause"], answer["readable_from"]})
	status, answer, _ = w.get(w.admin, "/vor/v1/senders/"+w.anna.ID+"/streams/"+run+"/records")
	require.Equal(t, 200, status)
	require.Empty(t, answer["records"])
	// The index may know before the table does.
	w.h.ended = nil
	for i := range w.h.streams {
		if w.h.streams[i].ID == run {
			w.h.streams[i].State = domain.StreamDeleted
		}
	}
	status, _, code = w.get(w.admin, "/vor/v1/senders/"+w.anna.ID+"/streams/"+run)
	require.Equal(t, [2]any{410, "stream_deleted"}, [2]any{status, code})
	// While the table does not answer nothing is given out.
	w.h.endedErr = errors.New("away")
	status, _, code = w.get(w.admin, "/vor/v1/senders/"+w.anna.ID+"/streams/install")
	require.Equal(t, [2]any{503, "store_unavailable"}, [2]any{status, code})
}

func TestRecords(t *testing.T) {
	w := newWorld(t)
	records := "/vor/v1/senders/" + w.anna.ID + "/streams/" + run + "/records"
	status, answer, _ := w.get(w.reader, records)
	require.Equal(t, 200, status)
	list := answer["records"].([]any)
	require.Len(t, list, 5)
	hash := record.HashOf(w.lines[1])
	require.Equal(t, map[string]any{"seq": 2.0, "hash16": fmt.Sprintf("%x", hash[:16]), "ts": "2027-01-15T08:00:00.000Z", "kind": "net",
		"origin": "host.gateway", "outcome": "ok", "received_at": "2027-01-15T08:00:00.004Z", "block": 4.0}, list[1])
	require.NotContains(t, list[0], "ts", "the record says no time")
	require.Empty(t, w.h.read, "no segment is opened for a list without content")

	status, answer, _ = w.get(w.reader, records+"?from_seq=2&limit=2")
	require.Equal(t, 200, status)
	require.Len(t, answer["records"], 2)
	require.EqualValues(t, 4, answer["next_from_seq"])
	status, answer, _ = w.get(w.reader, records+"?from_seq=4&limit=2")
	require.Equal(t, 200, status)
	require.Len(t, answer["records"], 2)
	require.NotContains(t, answer, "next_from_seq")
	status, answer, _ = w.get(w.reader, records+"?kind=file")
	require.Equal(t, 200, status)
	require.Len(t, answer["records"], 3)
	status, answer, _ = w.get(w.reader, records+"?from_seq=9")
	require.Equal(t, 200, status)
	require.Equal(t, []any{}, answer["records"])
	for query, field := range map[string]string{"from_seq=0": "from_seq", "from_seq=x": "from_seq", "kind=Net": "kind", "content=yes": "content",
		"limit=-1": "limit", "cursor=abc": "cursor"} {
		status, answer, code := w.get(w.admin, records+"?"+query)
		require.Equal(t, [2]any{400, "invalid_request"}, [2]any{status, code}, query)
		require.Equal(t, field, answer["field"], query)
	}

	// What a record says is its own permission, and it is asked before anything is read.
	status, _, code := w.get(w.reader, records+"?content=true")
	require.Equal(t, [2]any{403, "forbidden"}, [2]any{status, code})
	status, _, code = w.get(w.reader, "/vor/v1/senders/"+w.ben.ID+"/streams/"+run+"/records?content=true")
	require.Equal(t, [2]any{403, "forbidden"}, [2]any{status, code}, "not even that there is no such stream")
	status, _, _ = w.get(w.reader, records+"?content=false")
	require.Equal(t, 200, status)
	require.Empty(t, w.h.read)

	// With it: byte for byte what the sender sent.
	status, answer, _ = w.get(w.admin, records+"?content=true")
	require.Equal(t, 200, status)
	for i, one := range answer["records"].([]any) {
		is := one.(map[string]any)
		got, err := base64.StdEncoding.DecodeString(is["bytes"].(string))
		require.NoError(t, err)
		require.Equal(t, w.lines[i], got)
		require.Equal(t, record.HashOf(w.lines[i]).String(), is["hash"])
		require.EqualValues(t, i+1, is["seq"])
	}
	require.Equal(t, []string{"seg/a", "seg/b"}, w.h.read)
	// Only the segments of the page are opened.
	w.h.read = nil
	status, answer, _ = w.get(w.admin, records+"?content=true&from_seq=4")
	require.Equal(t, 200, status)
	require.Len(t, answer["records"], 2)
	require.Equal(t, []string{"seg/b"}, w.h.read)
	w.h.read = nil
	status, answer, _ = w.get(w.admin, records+"?content=true&kind=net&limit=1")
	require.Equal(t, 200, status)
	got, _ := base64.StdEncoding.DecodeString(answer["records"].([]any)[0].(map[string]any)["bytes"].(string))
	require.Equal(t, w.lines[1], got)
	require.EqualValues(t, 4, answer["next_from_seq"])
	require.Equal(t, []string{"seg/a"}, w.h.read, "one more row is asked of the index, and no segment for it")

	// An index that names another record than the segment holds is not believed.
	folder := w.anna.Owner + " " + deviceOne + " " + run + " "
	changed := w.h.segments[folder+"seg/b key/a"]
	changed.Records = [][]byte{w.lines[4], w.lines[3]}
	w.h.segments[folder+"seg/b key/a"] = changed
	status, answer, code = w.get(w.admin, records+"?content=true")
	require.Equal(t, [2]any{503, "store_unavailable"}, [2]any{status, code})
	require.Equal(t, "index", answer["store"])
	w.h.stretches[deviceOne+" "+run] = w.h.stretches[deviceOne+" "+run][:1]
	status, answer, code = w.get(w.admin, records+"?content=true")
	require.Equal(t, [2]any{503, "store_unavailable"}, [2]any{status, code}, "a record that no segment of the index holds")
	require.Equal(t, "index", answer["store"])
	status, _, _ = w.get(w.admin, records+"?content=true&limit=3")
	require.Equal(t, 200, status)
}

func TestLedger(t *testing.T) {
	w := newWorld(t)
	status, answer, _ := w.get(w.reader, "/vor/v1/ledger/head")
	require.Equal(t, 200, status)
	line := []byte(`{"kind":"segment","n":5}`)
	require.Equal(t, map[string]any{"n": 5.0, "hash": record.HashOf([]byte{5}).String(), "at": "2027-01-15T08:00:00.005Z",
		"header": base64.StdEncoding.EncodeToString([]byte("the signed header of block 5")), "entry_hashes": []any{record.HashOf(line).String()}}, answer)
	// The mark only spares reading: a ledger that is further than the tables say is read to its end.
	for _, mark := range []int64{0, 1, 5} {
		w.h.mark = mark
		status, answer, _ = w.get(w.reader, "/vor/v1/ledger/head")
		require.Equal(t, [2]any{200, 5.0}, [2]any{status, answer["n"]}, mark)
	}

	status, answer, _ = w.get(w.reader, "/vor/v1/ledger/blocks")
	require.Equal(t, 200, status)
	require.Len(t, answer["blocks"], 5)
	require.NotContains(t, answer["blocks"].([]any)[0], "entries")
	require.NotContains(t, answer, "next_from")
	status, answer, _ = w.get(w.reader, "/vor/v1/ledger/blocks?from=2&limit=2&entries=true")
	require.Equal(t, 200, status)
	blocks := answer["blocks"].([]any)
	require.Len(t, blocks, 2)
	require.Equal(t, [2]any{2.0, []any{`{"kind":"segment","n":2}`}}, [2]any{blocks[0].(map[string]any)["n"], blocks[0].(map[string]any)["entries"]})
	require.EqualValues(t, 4, answer["next_from"])
	status, answer, _ = w.get(w.reader, "/vor/v1/ledger/blocks?from=6")
	require.Equal(t, 200, status)
	require.Equal(t, []any{}, answer["blocks"])
	for query, field := range map[string]string{"from=0": "from", "entries=1": "entries", "limit=201": "limit"} {
		status, answer, code := w.get(w.reader, "/vor/v1/ledger/blocks?"+query)
		require.Equal(t, [2]any{400, "invalid_request"}, [2]any{status, code}, query)
		require.Equal(t, field, answer["field"], query)
	}

	w.h.blocks = nil
	status, _, code := w.get(w.reader, "/vor/v1/ledger/head")
	require.Equal(t, [2]any{404, "not_found"}, [2]any{status, code}, "an empty ledger has no head")
}

// Each kind of thing comes from its own store. One that is away fails only what needs it.
func TestAStoreThatIsAway(t *testing.T) {
	w := newWorld(t)
	stream := "/vor/v1/senders/" + w.anna.ID + "/streams/" + run
	answers := func(token, path string) [2]any {
		t.Helper()
		status, answer, code := w.get(token, path)
		if status == 503 {
			return [2]any{code, answer["store"]}
		}
		return [2]any{status, nil}
	}
	ok := [2]any{200, nil}
	away := func(store string) [2]any { return [2]any{"store_unavailable", store} }

	w.h.noIndex = true
	for _, path := range []string{"/vor/v1/streams", stream, stream + "/records", stream + "/records?content=true"} {
		require.Equal(t, away("index"), answers(w.admin, path), path)
	}
	for _, path := range []string{"/vor/v1/senders", "/vor/v1/senders/" + w.anna.ID, "/vor/v1/ledger/head", "/vor/v1/ledger/blocks"} {
		require.Equal(t, ok, answers(w.reader, path), path)
	}
	_, answer, _ := w.get(w.reader, "/vor/v1/senders/"+w.anna.ID)
	require.NotContains(t, answer, "records", "what it has sent is not known now")
	require.Len(t, answer["keys"], 2)
	w.h.noIndex = false

	w.h.noObjects = true
	for _, path := range []string{"/vor/v1/ledger/head", "/vor/v1/ledger/blocks", stream + "/records?content=true"} {
		require.Equal(t, away("objects"), answers(w.admin, path), path)
	}
	for _, path := range []string{"/vor/v1/senders", "/vor/v1/streams", stream, stream + "/records"} {
		require.Equal(t, ok, answers(w.reader, path), path)
	}
	w.h.noObjects = false

	w.h.noTables = true
	for _, path := range []string{"/vor/v1/senders", "/vor/v1/senders/" + w.anna.ID, stream, stream + "/records", "/vor/v1/streams?sender=" + w.anna.ID} {
		require.Equal(t, away("database"), answers(w.reader, path), path)
	}
	require.Equal(t, ok, answers(w.reader, "/vor/v1/ledger/head"), "the mark only spares reading")
}

// While the settings are not there the routes have no service.
func TestNoServiceYet(t *testing.T) {
	clock := testkit.Clock(time.UnixMicro(at))
	cache := testkit.Cache(clock)
	issuer := testkit.NewIssuer(t, cache, clock)
	rt := authz.NewRouter(authz.Deps{Limits: httpx.Limits{Product: "vor", Cache: cache, Clock: clock, Proxies: 1}, BaseURL: issuer.Base,
		InstallState: func(context.Context) (string, error) { return "installed", nil }, Verifier: issuer.Verifier()})
	Register(rt, func() *Service { return nil })
	server := httptest.NewServer(rt.Public())
	t.Cleanup(server.Close)
	w := &world{t: t, url: server.URL}
	status, _, code := w.get(issuer.Token(t, map[string]any{"role": "reader"}), "/vor/v1/ledger/head")
	require.Equal(t, [2]any{503, "store_unavailable"}, [2]any{status, code})
}
