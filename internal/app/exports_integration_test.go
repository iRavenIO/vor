//go:build integration

package app

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"crypto/sha512"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/export"
	ingestion "github.com/iRavenIO/vor/internal/ingest"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/store"
	checks "github.com/iRavenIO/vor/internal/verify"
)

// noted sends the commands to the queue of the stack and keeps what it sent.
type noted struct {
	queue *queue.Conn
	sent  []domain.ExportNote
}

func (n *noted) PublishAs(ctx context.Context, subject, id string, actor queue.Actor, data any) error {
	if err := n.queue.PublishAs(ctx, subject, id, actor, data); err != nil {
		return err
	}
	n.sent = append(n.sent, data.(domain.ExportNote))
	return nil
}

// fetched gets a file by its signed address and holds it against the hash that the export names.
func fetched(t *testing.T, file map[string]any) []byte {
	t.Helper()
	r, err := http.NewRequestWithContext(t.Context(), http.MethodGet, file["url"].(string), nil)
	require.NoError(t, err)
	answer, err := http.DefaultClient.Do(r)
	require.NoError(t, err)
	defer func() { _ = answer.Body.Close() }()
	require.Equal(t, 200, answer.StatusCode)
	body, err := io.ReadAll(answer.Body)
	require.NoError(t, err)
	sum := sha512.Sum384(body)
	require.Equal(t, "sha384:"+hex.EncodeToString(sum[:]), file["sha384"])
	require.EqualValues(t, len(body), file["bytes"])
	return body
}

// exportsOf gives the entries export of the ledger.
func (s *sending) exportsOf(t *testing.T) (out []ledger.Entry) {
	t.Helper()
	require.NoError(t, s.reader.Blocks(t.Context(), 0, func(b *ledger.Block) error {
		for _, e := range b.Entries {
			if e.Kind == ledger.KindExport {
				out = append(out, e)
			}
		}
		return nil
	}))
	return out
}

// A run is checked where it lies, taken out with what the ledger says of it, and checked again with the program of the
// log format, which knows nothing of Vör. The ledger says once that it was taken out, and the files go after a day.
func TestExport_ARunIsTakenOutAndChecked(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	owner, _, admin := s.tokens(t)
	d := c.device(t, owner, admin, deviceOne, 1)
	x := c.index(t)
	r := c.reading(t, x)
	reader := s.issuer.Token(t, map[string]any{"role": "reader"})
	ctx := t.Context()
	made := s.eventsOf(t, "odin.vor.export.>")

	clk := testkit.Clock(time.Now())
	rows := &store.Exports{DB: c.db, Tenant: c.stack.Tenant, Clock: clk}
	commands := &noted{queue: c.stack.Queue()}
	var work []func()
	exports := &export.Service{Runs: r.reads, Index: x.rows, Chain: c.reader, Files: c.objects, Sealed: c.objects, Rows: rows, Commands: commands,
		Clock: clk, Tenant: c.stack.Tenant, Origin: s.issuer.Base, KeepHours: func() int64 { return 24 },
		Start: func(one func()) { work = append(work, one) }}
	r.reads.Exports = exports
	exporter := &ingestion.Exporter{Exports: rows, People: c.people, Ledger: c.ledger, Blocks: c.reader, Events: c.stack.Queue()}
	// take asks for an export, makes its files, lets the ledger take the command twice, and gives the ready export.
	take := func(body map[string]any) map[string]any {
		t.Helper()
		status, answer := r.call(t, "POST", "/vor/v1/exports", admin, body)
		require.Equal(t, 202, status, answer)
		id := answer["id"].(string)
		status, answer = r.call(t, "GET", "/vor/v1/exports/"+id, admin, nil)
		require.Equal(t, [2]any{409, "export_not_ready"}, [2]any{status, answer["code"]})
		for _, one := range work {
			one()
		}
		work = nil
		// The files are there, and nothing is given out before the ledger has its entry.
		status, answer = r.call(t, "GET", "/vor/v1/exports/"+id, admin, nil)
		require.Equal(t, [2]any{409, "export_not_ready"}, [2]any{status, answer["code"]})
		note := commands.sent[len(commands.sent)-1]
		require.Equal(t, id, note.ID)
		before := len(s.exportsOf(t))
		require.NoError(t, exporter.Note(ctx, note))
		require.NoError(t, exporter.Note(ctx, note))
		require.Len(t, s.exportsOf(t), before+1, "the same command twice is one entry")
		status, answer = r.call(t, "GET", "/vor/v1/exports/"+id, admin, nil)
		require.Equal(t, 200, status, answer)
		require.Equal(t, "ready", answer["state"])
		return answer
	}

	run := d.NewRun(t)
	d.Add(t, run, 3)
	require.EqualValues(t, 5, d.Seal(t, run))
	d.Add(t, run, 2)
	require.EqualValues(t, 8, d.Seal(t, run))
	for _, stretch := range [][2]int64{{1, 5}, {6, 8}} {
		status, answer, _ := c.post(t, owner, d.Batch(t, run, stretch[0], stretch[1]))
		require.Equal(t, 200, status, answer)
	}
	entries, _ := d.Entries(t, 1, 0)
	status, answer, _ := c.post(t, owner, d.InstallBatch(t, 1, 0))
	require.Equal(t, 200, status, answer)
	require.NoError(t, c.registry.Keep(ctx))
	require.NoError(t, x.indexer.Sweep(ctx))
	status, answer = r.call(t, "GET", "/vor/v1/senders?state=active", reader, nil)
	require.Equal(t, 200, status, answer)
	is := answer["senders"].([]any)[0].(map[string]any)
	id := is["id"].(string)
	var keys []string
	for _, key := range is["key_ids"].([]any) {
		keys = append(keys, key.(string))
	}
	verify := "/vor/v1/senders/" + id + "/streams/" + run + "/verify"

	// The run has no end yet: it is proven up to its last record.
	status, answer = r.call(t, "POST", verify, reader, nil)
	require.Equal(t, 200, status, answer)
	require.Equal(t, map[string]any{"verdict": "not_ended", "records": 8.0, "sealed_through": 8.0}, answer)

	// Who may not read what a record says cannot take a run out.
	status, answer = r.call(t, "POST", "/vor/v1/exports", reader, map[string]any{"sender": id, "stream": run})
	require.Equal(t, [2]any{403, "forbidden"}, [2]any{status, answer["code"]})
	status, answer = r.call(t, "POST", "/vor/v1/exports", admin, map[string]any{"sender": id, "stream": "run_01JABCDEFGHJKMNPQRSTVWXYZ0"})
	require.Equal(t, [2]any{404, "stream_not_found"}, [2]any{status, answer["code"]})
	require.Empty(t, work)

	// The live run is taken out. Its file says that it is live, and the reader of the log format finds nothing else.
	live := take(map[string]any{"sender": id, "stream": run})
	require.Equal(t, [3]any{id, deviceOne, run}, [3]any{live["sender"], live["device_id"], live["stream"]})
	files := live["files"].([]any)
	require.Len(t, files, 2)
	require.Equal(t, []any{run + ".jsonl", run + ".vor.jsonl"}, []any{files[0].(map[string]any)["name"], files[1].(map[string]any)["name"]})
	file := fetched(t, files[0].(map[string]any))
	out, err := record.ReadExport(file)
	require.NoError(t, err)
	require.True(t, out.KeysAre(keys...))
	said := out.Verify(record.PolicyHybrid)
	require.Len(t, said.Faults, 1, "%v", said.Faults)
	require.Equal(t, record.FaultNotEnded, said.Faults[0].Kind)
	require.Equal(t, 8, said.Records)

	// The entry names the export, the run and the hash of the run file, and who asked as a reference.
	entered := s.exportsOf(t)
	require.Len(t, entered, 1)
	text := func(v record.Value, name string) string { out, _ := v.Get(name).Text(); return out }
	require.Equal(t, []any{live["id"], deviceOne, run, files[0].(map[string]any)["sha384"]},
		[]any{text(entered[0].Value, "id"), text(entered[0].Value, "device_id"), text(entered[0].Value, "stream"), text(entered[0].Value, "file_sha384")})
	require.Equal(t, live["by"], text(entered[0].Value.Get("by"), "ref"))
	var event queue.Message
	select {
	case event = <-made:
	case <-time.After(30 * time.Second):
		t.Fatal("no event says that the export was made")
	}
	require.Equal(t, "vor.export.made", event.Type)

	// The evidence: every block that speaks of the sender or of the run, as it was signed, and the newest header.
	var want []string
	var newest *ledger.Block
	row, found, err := rows.One(ctx, live["id"].(string))
	require.NoError(t, err)
	require.True(t, found)
	require.Less(t, row.Head, int64(live["block"].(float64)), "the entry of the export came after its files")
	require.NoError(t, s.reader.Blocks(ctx, 0, func(b *ledger.Block) error {
		// What was written after the files were made is not in them.
		if b.N > row.Head {
			return nil
		}
		newest = b
		for _, e := range b.Entries {
			if export.Concerns(e, deviceOne, run) {
				want = append(want, base64.StdEncoding.EncodeToString(b.Signed))
				break
			}
		}
		return nil
	}))
	require.GreaterOrEqual(t, len(want), 4, "the enrolment, the approval, and the segments of the run and of the installation log")
	var lines []map[string]any
	scan := bufio.NewScanner(bytes.NewReader(fetched(t, files[1].(map[string]any))))
	scan.Buffer(nil, 1<<24)
	for scan.Scan() {
		var line map[string]any
		require.NoError(t, json.Unmarshal(scan.Bytes(), &line))
		lines = append(lines, line)
	}
	require.Equal(t, []any{"vor-evidence/v1", c.stack.Tenant, s.issuer.Base, deviceOne, run},
		[]any{lines[0]["schema"], lines[0]["tenant"], lines[0]["origin"], lines[0]["device_id"], lines[0]["stream"]})
	var got []string
	for _, line := range lines[1 : len(lines)-1] {
		header, err := base64.StdEncoding.DecodeString(line["header"].(string))
		require.NoError(t, err)
		require.NotEmpty(t, header)
		require.NotEmpty(t, line["entry_hashes"])
		require.NotEmpty(t, line["entries"])
		concerns := false
		for _, entry := range line["entries"].([]any) {
			value, err := record.Parse([]byte(entry.(string)), record.MaxLine)
			require.NoError(t, err)
			concerns = concerns || export.Concerns(ledger.Entry{Value: value}, deviceOne, run)
		}
		if concerns {
			got = append(got, line["header"].(string))
		}
	}
	require.Equal(t, want, got)
	require.Equal(t, map[string]any{"head": base64.StdEncoding.EncodeToString(newest.Signed)}, lines[len(lines)-1])

	// The checks of the program that needs no Odin say the same of the two files: proven up to the newest seal.
	receipt, err := s.inside(t).openKeys(ctx)
	require.NoError(t, err)
	var vorKeys []string
	for _, signer := range receipt.signers {
		vorKeys = append(vorKeys, signer.Public().ID())
	}
	liveEvidence := fetched(t, files[1].(map[string]any))
	report, err := checks.CheckRun(checks.RunFiles{Run: file, Evidence: liveEvidence, SenderKeys: keys, VorKeys: vorKeys})
	require.NoError(t, err)
	require.Equal(t, "proven up to record 8, not ended", report.Verdict(), report.Said)
	require.Equal(t, 0, report.Exit())

	// The run ends. Now it is proven, and Aviary's own program accepts the file of its export.
	last := d.End(t, run)
	status, answer, _ = c.post(t, owner, d.Batch(t, run, 9, last))
	require.Equal(t, 200, status, answer)
	status, answer, _ = c.post(t, owner, d.InstallBatch(t, int64(len(entries))+1, 0))
	require.Equal(t, 200, status, answer)
	require.NoError(t, x.indexer.Sweep(ctx))
	status, answer = r.call(t, "POST", verify, reader, nil)
	require.Equal(t, 200, status, answer)
	require.Equal(t, map[string]any{"verdict": "proven", "records": float64(last), "sealed_through": float64(last)}, answer)
	ended := take(map[string]any{"sender": id, "stream": run})
	folder := t.TempDir()
	name := filepath.Join(folder, run+".jsonl")
	require.NoError(t, os.WriteFile(name, fetched(t, ended["files"].([]any)[0].(map[string]any)), 0o600))
	program := filepath.Join(folder, "aviary-verify")
	build := exec.CommandContext(ctx, "go", "build", "-o", program, "github.com/iRavenIO/aviary/go/record/cmd/aviary-verify")
	build.Env = append(os.Environ(), "GOWORK=off")
	told, err := build.CombinedOutput()
	require.NoError(t, err, string(told))
	args := []string{"--file", name}
	for _, key := range keys {
		args = append(args, "--key", key)
	}
	told, err = exec.CommandContext(ctx, program, args...).CombinedOutput()
	require.NoError(t, err, string(told))

	// Vör's own program checks the two files with the ids of the keys, and with nothing else.
	evidence := filepath.Join(folder, run+".vor.jsonl")
	endedRun, endedEvidence := fetched(t, ended["files"].([]any)[0].(map[string]any)), fetched(t, ended["files"].([]any)[1].(map[string]any))
	require.NoError(t, os.WriteFile(evidence, endedEvidence, 0o600))
	program = filepath.Join(folder, "vor-verify")
	build = exec.CommandContext(ctx, "go", "build", "-o", program, "github.com/iRavenIO/vor/cmd/vor-verify")
	build.Env = append(os.Environ(), "GOWORK=off")
	told, err = build.CombinedOutput()
	require.NoError(t, err, string(told))
	var given []string
	for _, key := range keys {
		given = append(given, "--sender-key", key)
	}
	for _, key := range vorKeys {
		given = append(given, "--vor-key", key)
	}
	lastLine := func(told []byte) string {
		lines := bytes.Split(bytes.TrimSpace(told), []byte{'\n'})
		return string(lines[len(lines)-1])
	}
	told, err = exec.CommandContext(ctx, program, append([]string{"run", name, evidence}, given...)...).CombinedOutput()
	require.NoError(t, err, string(told))
	require.Equal(t, "proven", lastLine(told))
	// Without the ids the files only fit together, and the program does not end with 0.
	told, err = exec.CommandContext(ctx, program, "run", name, evidence).CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, string(told))
	require.Equal(t, 1, exit.ExitCode())
	require.Equal(t, "fits together, keys not compared", lastLine(told))

	// The files are changed, one thing at a time.
	faulty := func(in checks.RunFiles, kind string) {
		t.Helper()
		in.SenderKeys, in.VorKeys = keys, vorKeys
		report, err := checks.CheckRun(in)
		require.NoError(t, err)
		require.Equal(t, checks.Fault, report.State, report.Verdict())
		if kind != "" {
			require.Equal(t, kind, report.Fault.Kind, report.Verdict())
		}
	}
	// A record says another number.
	faulty(checks.RunFiles{Run: bytes.Replace(endedRun, []byte(`"seq":3`), []byte(`"seq":4`), 1), Evidence: endedEvidence}, "")
	// The evidence is the one of the live run: it does not cover the end.
	faulty(checks.RunFiles{Run: endedRun, Evidence: liveEvidence}, checks.FaultCount)
	// The run file is the live one, with the evidence of the ended run.
	faulty(checks.RunFiles{Run: file, Evidence: endedEvidence}, checks.FaultCount)
	// The keys of Vör are given as the keys of the sender.
	report, err = checks.CheckRun(checks.RunFiles{Run: endedRun, Evidence: endedEvidence, SenderKeys: vorKeys, VorKeys: vorKeys})
	require.NoError(t, err)
	require.Equal(t, checks.FaultKeys, report.Fault.Kind, report.Verdict())
	// The keys of the sender are given as the keys of Vör: no header is signed.
	report, err = checks.CheckRun(checks.RunFiles{Run: endedRun, Evidence: endedEvidence, SenderKeys: keys, VorKeys: keys})
	require.NoError(t, err)
	require.Equal(t, checks.FaultReceipt, report.Fault.Kind, report.Verdict())

	// The whole ledger is taken out: every block up to the newest, under its name.
	top, _ := s.blocks(t)
	whole := take(map[string]any{"ledger": true})
	require.Equal(t, true, whole["ledger"])
	require.Len(t, whole["files"], 1)
	in := tar.NewReader(bytes.NewReader(fetched(t, whole["files"].([]any)[0].(map[string]any))))
	for n := int64(1); n <= top; n++ {
		h, err := in.Next()
		require.NoError(t, err)
		require.Equal(t, ledger.Key(n), h.Name)
		body, err := io.ReadAll(in)
		require.NoError(t, err)
		stored, err := c.objects.Get(ctx, ledger.Key(n))
		require.NoError(t, err)
		same, err := io.ReadAll(stored)
		_ = stored.Close()
		require.NoError(t, err)
		require.Equal(t, same, body)
		require.NoError(t, os.MkdirAll(filepath.Join(folder, filepath.Dir(h.Name)), 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(folder, h.Name), body, 0o600))
	}
	_, err = in.Next()
	require.ErrorIs(t, err, io.EOF)
	// The program checks the copy of the ledger as it came out of the file.
	told, err = exec.CommandContext(ctx, program, append([]string{"ledger", filepath.Join(folder, filepath.Dir(ledger.Key(1)))}, given[len(keys)*2:]...)...).
		CombinedOutput()
	require.NoError(t, err, string(told))
	require.Equal(t, "proven", lastLine(told))
	require.Len(t, s.exportsOf(t), 3)

	// A stored segment is changed: the check in place says so, with the block that names the segment.
	object, _ := s.segments(t, run)[0].Get("object").Text()
	stored, err := c.objects.Get(ctx, object)
	require.NoError(t, err)
	body, err := io.ReadAll(stored)
	_ = stored.Close()
	require.NoError(t, err)
	changed := bytes.Clone(body)
	changed[len(changed)/2] ^= 1
	require.NoError(t, c.objects.Put(ctx, object, bytes.NewReader(changed), int64(len(changed))))
	status, answer = r.call(t, "POST", verify, reader, nil)
	require.Equal(t, 200, status, answer)
	require.Equal(t, "fault", answer["verdict"])
	require.Equal(t, "segment", answer["fault"].(map[string]any)["kind"])
	require.EqualValues(t, 1, answer["fault"].(map[string]any)["seq"])
	require.NotZero(t, answer["fault"].(map[string]any)["block"])
	// And such a run is not taken out: there is nothing whole to give.
	status, answer = r.call(t, "POST", "/vor/v1/exports", admin, map[string]any{"sender": id, "stream": run})
	require.Equal(t, 202, status, answer)
	for _, one := range work {
		one()
	}
	work = nil
	status, answer = r.call(t, "GET", "/vor/v1/exports/"+answer["id"].(string), admin, nil)
	require.Equal(t, 200, status, answer)
	require.Equal(t, "failed", answer["state"])
	require.NoError(t, c.objects.Put(ctx, object, bytes.NewReader(body), int64(len(body))))

	// The files lie in clear under export/, and they are gone after 24 hours of the clock.
	left, err := c.objects.List(ctx, "export/", "")
	require.NoError(t, err)
	require.Len(t, left, 5)
	clk.Add(24*time.Hour - time.Minute)
	exports.Sweep(ctx)
	left, err = c.objects.List(ctx, "export/", "")
	require.NoError(t, err)
	require.Len(t, left, 5)
	clk.Add(2 * time.Minute)
	exports.Sweep(ctx)
	left, err = c.objects.List(ctx, "export/", "")
	require.NoError(t, err)
	require.Empty(t, left)
	status, answer = r.call(t, "GET", "/vor/v1/exports/"+live["id"].(string), admin, nil)
	require.Equal(t, 200, status, answer)
	require.Equal(t, "removed", answer["state"])
	require.NotContains(t, answer, "files")
}
