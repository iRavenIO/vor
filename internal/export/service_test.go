package export

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"crypto/sha512"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/vor/internal/domain"
	_ "github.com/iRavenIO/vor/internal/ingest" // the codes of the write side, which this side answers too
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/query"
	"github.com/iRavenIO/vor/internal/verify"
)

var errAway = errors.New("the store does not answer")

const sender = "snd_01jabcdefghjkmnpqrstvwxyz0"

// world is every store of the export service, in memory.
type world struct {
	t     *testing.T
	clock *testkit.FakeClock
	mu    sync.Mutex

	// What is stored of the run.
	held    query.Stored
	records int64
	blocks  []*ledger.Block
	reached int64
	about   []int64

	files, sealed map[string][]byte
	rows          map[string]domain.Export
	sent          []domain.ExportNote
	actors        []queue.Actor
	work          []func()
	// What does not answer.
	noQueue, noFiles bool
}

func (w *world) Stream(_ context.Context, id, stream string) (domain.StreamHead, error) {
	if id != sender {
		return domain.StreamHead{}, errs.New("sender_not_found")
	}
	if stream != w.held.Run.RunID {
		return domain.StreamHead{}, errs.New("stream_not_found")
	}
	return domain.StreamHead{Stream: domain.Stream{Device: device, ID: stream, Seq: w.records}}, nil
}

func (w *world) Stored(context.Context, string, string, int64) (query.Stored, error) {
	return w.held, nil
}

func (w *world) Head(context.Context) (*ledger.Block, error) {
	if len(w.blocks) == 0 {
		return nil, nil
	}
	return w.blocks[len(w.blocks)-1], nil
}

func (w *world) Reached(context.Context) (int64, error) { return w.reached, nil }

func (w *world) About(context.Context, string, string) ([]int64, error) { return w.about, nil }

func (w *world) Stamps(_ context.Context, first, last int64, most int) (out []int64, err error) {
	newest := int64(0)
	for _, b := range w.blocks {
		if b.N > w.reached || !slices.ContainsFunc(b.Entries, func(e ledger.Entry) bool { return e.Kind == ledger.KindTimestamp }) {
			continue
		}
		if b.N < first {
			newest = b.N
		} else if b.N > last && len(out) < most {
			out = append(out, b.N)
		}
	}
	if newest > 0 {
		out = append([]int64{newest}, out...)
	}
	return out, nil
}

func (w *world) Block(_ context.Context, n int64) (*ledger.Block, error) {
	if n < 1 || n > int64(len(w.blocks)) {
		return nil, ledger.ErrBehind
	}
	return w.blocks[n-1], nil
}

func (w *world) Blocks(_ context.Context, n int64, each func(b *ledger.Block) error) error {
	for _, b := range w.blocks {
		if b.N > n {
			if err := each(b); err != nil {
				return err
			}
		}
	}
	return nil
}

// objects is one area of the object store.
type objects struct {
	w  *world
	of *map[string][]byte
}

func (o objects) PutIfAbsent(_ context.Context, key string, r io.Reader, size int64) (bool, error) {
	if o.w.noFiles {
		return false, errAway
	}
	body, err := io.ReadAll(r)
	if err != nil {
		return false, err
	}
	if int64(len(body)) != size {
		return false, errors.New("the object has another size than was said")
	}
	o.w.mu.Lock()
	defer o.w.mu.Unlock()
	if _, there := (*o.of)[key]; there {
		return false, nil
	}
	(*o.of)[key] = body
	return true, nil
}

func (o objects) List(_ context.Context, prefix, after string) (out []blob.Object, err error) {
	o.w.mu.Lock()
	defer o.w.mu.Unlock()
	for key, body := range *o.of {
		if strings.HasPrefix(key, prefix) && key > after {
			out = append(out, blob.Object{Key: key, Size: int64(len(body)), Modified: made})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	// Pages of two, so that a list is asked for more than once.
	return out[:min(len(out), 2)], nil
}

func (o objects) Get(_ context.Context, key string) (io.ReadCloser, error) {
	o.w.mu.Lock()
	defer o.w.mu.Unlock()
	body, ok := (*o.of)[key]
	if !ok {
		return nil, errs.New("not_found")
	}
	return io.NopCloser(bytes.NewReader(body)), nil
}

func (o objects) Delete(_ context.Context, key string) error {
	o.w.mu.Lock()
	defer o.w.mu.Unlock()
	delete(*o.of, key)
	return nil
}

func (o objects) Presign(_ context.Context, method, key string, life time.Duration) (string, error) {
	return "https://objects.example/" + key + "?" + method + "=" + life.String(), nil
}

func (w *world) Add(_ context.Context, e domain.Export) error {
	e.State, e.Asked, e.Files = domain.ExportPending, w.clock.Now().UnixMilli(), nil
	w.rows[e.ID] = e
	return nil
}

func (w *world) One(_ context.Context, id string) (domain.Export, bool, error) {
	e, ok := w.rows[id]
	return e, ok, nil
}

func (w *world) Made(_ context.Context, id string, files []domain.ExportFile, head int64) error {
	e := w.rows[id]
	e.State, e.Files, e.Head = domain.ExportMade, files, head
	w.rows[id] = e
	return nil
}

func (w *world) state(id, state string, from ...string) {
	e := w.rows[id]
	for _, was := range from {
		if e.State == was {
			e.State = state
		}
	}
	w.rows[id] = e
}

func (w *world) Failed(_ context.Context, id string) error {
	w.state(id, domain.ExportFailed, domain.ExportPending, domain.ExportMade)
	return nil
}

func (w *world) Removed(_ context.Context, id string) error {
	w.state(id, domain.ExportRemoved, w.rows[id].State)
	return nil
}

func (w *world) Before(_ context.Context, asked int64, limit int, state, or string) (out []domain.Export, err error) {
	for _, e := range w.rows {
		if e.Asked < asked && (e.State == state || e.State == or) && len(out) < limit {
			out = append(out, e)
		}
	}
	return out, nil
}

func (w *world) PublishAs(_ context.Context, subject, id string, actor queue.Actor, data any) error {
	if w.noQueue {
		return errAway
	}
	note := data.(domain.ExportNote)
	if subject != domain.NoteCommand || id != "vor-note-"+note.ID {
		return errors.New("another command than that of an export")
	}
	w.sent, w.actors = append(w.sent, note), append(w.actors, actor)
	return nil
}

// run does the work that the requests left.
func (w *world) run() {
	for _, work := range w.work {
		work()
	}
	w.work = nil
}

func newService(t *testing.T) (*world, *Service) {
	t.Helper()
	_, run, keys, lines := held(t, true)
	w := &world{t: t, clock: testkit.Clock(made), files: map[string][]byte{}, sealed: map[string][]byte{}, rows: map[string]domain.Export{},
		records: int64(len(lines))}
	segment := entry(t, text("kind", "segment"), text("device_id", device), text("stream", run.RunID))
	for n := int64(1); n <= 4; n++ {
		b := &ledger.Block{Header: ledger.Header{N: n}, Signed: []byte{'h', byte('0' + n)}}
		switch n {
		case 1:
			b.Entries = []ledger.Entry{entry(t, text("kind", "epoch"))}
		case 2, 4:
			b.Entries = []ledger.Entry{segment}
		case 3:
			b.Entries = []ledger.Entry{entry(t, text("kind", "segment"), text("device_id", other), text("stream", run.RunID))}
		}
		w.blocks = append(w.blocks, b)
		w.sealed[ledger.Key(n)] = bytes.Repeat([]byte{byte('0' + n)}, int(100*n))
	}
	// The index has seen the first two blocks. The fourth speaks of the run too, and the index does not know it yet.
	w.reached, w.about = 2, []int64{1, 2}
	run.Records = nil
	w.held = query.Stored{Run: run, Keys: keys, Lines: lines, Blocks: w.blocks[1:2]}
	s := &Service{Runs: w, Index: w, Chain: w, Files: objects{w, &w.files}, Sealed: objects{w, &w.sealed}, Rows: w, Commands: w, Clock: w.clock,
		Tenant: "tnt_one", Origin: "https://odin.example", KeepHours: func() int64 { return 24 },
		Start: func(work func()) { w.work = append(w.work, work) }}
	return w, s
}

var anna = credential.Caller{Kind: credential.User, User: "usr_anna"}

func code(err error) string {
	var e *errs.Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ""
}

func sha384(body []byte) string {
	sum := sha512.Sum384(body)
	return "sha384:" + hex.EncodeToString(sum[:])
}

func TestExport_OfARun(t *testing.T) {
	w, s := newService(t)
	run := w.held.Run.RunID
	asked, err := s.Ask(t.Context(), anna, sender, run, false)
	require.NoError(t, err)
	require.Equal(t, []string{domain.ExportPending, sender, device, run}, []string{asked.State, asked.Sender, asked.Device, asked.Stream})
	// The request is answered before anything is made.
	require.Empty(t, w.files)
	_, _, err = s.One(t.Context(), asked.ID)
	require.Equal(t, "export_not_ready", code(err))
	w.run()

	// Two files, in clear, under the id of the export.
	at := "export/" + asked.ID + "/"
	require.Len(t, w.files, 2)
	file, evidence := w.files[at+run+".jsonl"], w.files[at+run+".vor.jsonl"]
	x, err := record.ReadExport(file)
	require.NoError(t, err)
	_, trusted := x.Trusted(record.PolicyHybrid, run, idsOf(w.held.Keys)...)
	require.True(t, trusted)
	var lines []map[string]any
	scan := bufio.NewScanner(bytes.NewReader(evidence))
	for scan.Scan() {
		var line map[string]any
		require.NoError(t, json.Unmarshal(scan.Bytes(), &line))
		lines = append(lines, line)
	}
	// Block 1 began the epoch. The blocks 2 and 4 speak of the run: the one the index knew, and the one it had not
	// reached. The head is the newest.
	require.Len(t, lines, 5)
	require.Equal(t, "aDE=", lines[1]["header"])
	require.Equal(t, []any{"tnt_one", "https://odin.example", device, run}, []any{lines[0]["tenant"], lines[0]["origin"], lines[0]["device_id"], lines[0]["stream"]})
	require.Equal(t, "aDI=", lines[2]["header"])
	require.Equal(t, "aDQ=", lines[3]["header"])
	require.Equal(t, map[string]any{"head": "aDQ="}, lines[4])

	// The row knows the files and the newest block, and the command names the run file and who asked.
	row := w.rows[asked.ID]
	require.Equal(t, domain.ExportMade, row.State)
	require.EqualValues(t, 4, row.Head)
	require.Equal(t, []domain.ExportFile{
		{Name: run + ".jsonl", Key: at + run + ".jsonl", Hash: sha384(file), Bytes: int64(len(file))},
		{Name: run + ".vor.jsonl", Key: at + run + ".vor.jsonl", Hash: sha384(evidence), Bytes: int64(len(evidence))}}, row.Files)
	require.Equal(t, []domain.ExportNote{{V: 1, ID: asked.ID, Device: device, Stream: run, File: sha384(file),
		By: domain.ExportBy{Kind: "user", User: "usr_anna", As: "member"}}}, w.sent)
	require.Equal(t, []queue.Actor{{Kind: "user", ID: "usr_anna"}}, w.actors)
	// The row itself never says who it was.
	require.Empty(t, row.By)

	// Until the ledger has its entry nothing is given out.
	_, _, err = s.One(t.Context(), asked.ID)
	require.Equal(t, "export_not_ready", code(err))
	row.State, row.By, row.Block = domain.ExportReady, "vp_anna", 5
	w.rows[asked.ID] = row
	got, files, err := s.One(t.Context(), asked.ID)
	require.NoError(t, err)
	require.Equal(t, row, got)
	require.Len(t, files, 2)
	require.Equal(t, "https://objects.example/"+at+run+".jsonl?GET=10m0s", files[0].URL)
	require.Equal(t, row.Files[1], files[1].ExportFile)
	require.Equal(t, made.Add(24*time.Hour).UnixMilli(), s.RemoveAt(got))
}

func TestExport_OfTheLedger(t *testing.T) {
	w, s := newService(t)
	key := credential.Caller{Kind: credential.Key, Key: "key_one", User: "usr_anna"}
	asked, err := s.Ask(t.Context(), key, "", "", true)
	require.NoError(t, err)
	require.Empty(t, asked.Device)
	// A block that is written while the copy is made is left out: the copy ends at the block that was the newest.
	w.sealed[ledger.Key(5)] = []byte("later")
	w.run()
	name := "export/" + asked.ID + "/ledger.tar"
	require.Len(t, w.files, 1)
	in := tar.NewReader(bytes.NewReader(w.files[name]))
	for n := int64(1); n <= 4; n++ {
		h, err := in.Next()
		require.NoError(t, err)
		require.Equal(t, ledger.Key(n), h.Name)
		body, err := io.ReadAll(in)
		require.NoError(t, err)
		require.Equal(t, w.sealed[ledger.Key(n)], body)
	}
	_, err = in.Next()
	require.ErrorIs(t, err, io.EOF)
	row := w.rows[asked.ID]
	require.Equal(t, []domain.ExportFile{{Name: "ledger.tar", Key: name, Hash: sha384(w.files[name]), Bytes: int64(len(w.files[name]))}}, row.Files)
	require.EqualValues(t, 4, row.Head)
	require.Equal(t, []domain.ExportNote{{V: 1, ID: asked.ID, File: row.Files[0].Hash, By: domain.ExportBy{Kind: "key", Key: "key_one", User: "usr_anna", As: "member"}}}, w.sent)
	require.Equal(t, []queue.Actor{{Kind: "key", ID: "key_one"}}, w.actors)
}

func TestExport_WhatIsRefused(t *testing.T) {
	w, s := newService(t)
	run := w.held.Run.RunID
	for name, ask := range map[string][3]string{
		"no sender":      {"sender_not_found", "snd_nothing", run},
		"another sender": {"sender_not_found", "snd_01jabcdefghjkmnpqrstvwxyz1", run},
		"no run":         {"invalid_request", sender, record.StreamInstall},
		"another run":    {"stream_not_found", sender, "run_01JABCDEFGHJKMNPQRSTVWXYZ9"},
	} {
		_, err := s.Ask(t.Context(), anna, ask[1], ask[2], false)
		require.Equal(t, ask[0], code(err), name)
	}
	w.records = verify.MaxRecords + 1
	_, err := s.Ask(t.Context(), anna, sender, run, false)
	require.Equal(t, "export_too_large", code(err))
	require.Empty(t, w.rows)
	require.Empty(t, w.work)
	for _, id := range []string{"vxp_nothing", "snd_01jabcdefghjkmnpqrstvwxyz0", "vxp_01jabcdefghjkmnpqrstvwxyz0"} {
		_, _, err = s.One(t.Context(), id)
		require.Equal(t, "export_not_found", code(err), id)
	}
}

// Whatever fails while an export is made: it has failed, and none of its files is left.
func TestExport_ThatFails(t *testing.T) {
	for name, breakIt := range map[string]func(w *world){
		"a segment does not open": func(w *world) { w.held.Damaged = &verify.Verdict{State: verify.Fault, Kind: "segment"} },
		"the object store":        func(w *world) { w.noFiles = true },
		"the queue":               func(w *world) { w.noQueue = true },
	} {
		w, s := newService(t)
		breakIt(w)
		asked, err := s.Ask(t.Context(), anna, sender, w.held.Run.RunID, false)
		require.NoError(t, err, name)
		w.run()
		require.Equal(t, domain.ExportFailed, w.rows[asked.ID].State, name)
		require.Empty(t, w.files, name)
		require.Empty(t, w.sent, name)
		// A failed export is shown as it is, without files.
		got, files, err := s.One(t.Context(), asked.ID)
		require.NoError(t, err, name)
		require.Equal(t, domain.ExportFailed, got.State, name)
		require.Empty(t, files, name)
	}
}

func TestSweep(t *testing.T) {
	w, s := newService(t)
	run := w.held.Run.RunID
	ask := func() string {
		asked, err := s.Ask(t.Context(), anna, sender, run, false)
		require.NoError(t, err)
		return asked.ID
	}
	ready := ask()
	w.run()
	w.state(ready, domain.ExportReady, domain.ExportMade)
	// One whose command never reached the ledger, and one that the program left while it made it.
	unheard := ask()
	w.run()
	left := ask()
	w.work = nil
	require.Len(t, w.files, 4)

	// Nothing happens to them before their time.
	w.clock.Add(29 * time.Minute)
	s.Sweep(t.Context())
	require.Equal(t, []string{domain.ExportReady, domain.ExportMade, domain.ExportPending}, []string{w.rows[ready].State, w.rows[unheard].State, w.rows[left].State})
	require.Len(t, w.files, 4)

	// After half an hour the two that did not come to their end have failed, and the files of the one are gone.
	w.clock.Add(2 * time.Minute)
	s.Sweep(t.Context())
	require.Equal(t, []string{domain.ExportReady, domain.ExportFailed, domain.ExportFailed}, []string{w.rows[ready].State, w.rows[unheard].State, w.rows[left].State})
	require.Len(t, w.files, 2)
	for key := range w.files {
		require.True(t, strings.HasPrefix(key, "export/"+ready+"/"), key)
	}

	// The files of a ready export are gone after 24 hours of the clock, and not a minute before.
	w.clock.Add(24*time.Hour - 32*time.Minute)
	s.Sweep(t.Context())
	require.Len(t, w.files, 2)
	w.clock.Add(2 * time.Minute)
	s.Sweep(t.Context())
	require.Empty(t, w.files)
	require.Equal(t, []string{domain.ExportRemoved, domain.ExportRemoved, domain.ExportRemoved}, []string{w.rows[ready].State, w.rows[unheard].State, w.rows[left].State})
	got, files, err := s.One(t.Context(), ready)
	require.NoError(t, err)
	require.Equal(t, domain.ExportRemoved, got.State)
	require.Empty(t, files)
}
