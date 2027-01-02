//go:build integration && proof

package app

import (
	"bufio"
	"encoding/base64"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/segment"
)

// proof is a run of the real programs, as scripts/proof.sh built them into the folder VOR_PROOF_BIN.
type proof struct {
	*sending
	t *testing.T
	// send is the address of ingest and read that of query.
	send, read *sendingCopy
	bin        string
}

// start runs a service until the end of the proof and comes back once its log has every one of these events.
func (p *proof) start(service string, events ...string) *sendingCopy {
	p.t.Helper()
	public := freeAddress(p.t)
	cmd := exec.Command(p.program, service)
	cmd.Env = append(slices.Clone(p.env), "ODIN_HTTP_ADDR="+public, "ODIN_INTERNAL_ADDR="+freeAddress(p.t))
	pipe, err := cmd.StdoutPipe()
	require.NoError(p.t, err)
	cmd.Stderr = os.Stderr
	require.NoError(p.t, cmd.Start())
	lines := bufio.NewScanner(pipe)
	lines.Buffer(nil, 1<<20)
	var said []string
	for len(events) > 0 {
		require.True(p.t, lines.Scan(), "%s ended: %s", service, strings.Join(said, "\n"))
		said = append(said, lines.Text())
		events = slices.DeleteFunc(events, func(e string) bool { return strings.Contains(lines.Text(), `"`+e+`"`) })
	}
	var rest sync.WaitGroup
	rest.Go(func() {
		for lines.Scan() {
			said = append(said, lines.Text())
		}
	})
	p.t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		rest.Wait()
		_ = cmd.Wait()
		if p.t.Failed() {
			fmt.Printf("the end of the log of %s:\n%s\n", service, strings.Join(said[max(0, len(said)-40):], "\n"))
		}
	})
	return &sendingCopy{sending: p.sending, url: "http://" + public}
}

// until asks again and again until it is so. Only the time of the whole proof ends it.
func (p *proof) until(so func() bool) {
	p.t.Helper()
	for !so() {
		select {
		case <-p.t.Context().Done():
			p.t.Fatal("the proof was ended")
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// tool runs a program that was built beside vor, and gives its exit code and the last line that it said.
func (p *proof) tool(name string, args ...string) (int, string, string) {
	p.t.Helper()
	out, err := exec.CommandContext(p.t.Context(), filepath.Join(p.bin, name), args...).CombinedOutput()
	code := 0
	if err != nil {
		var exit *exec.ExitError
		require.ErrorAs(p.t, err, &exit)
		code = exit.ExitCode()
	}
	all := strings.Split(strings.TrimSpace(string(out)), "\n")
	return code, all[len(all)-1], string(out)
}

// TestProof goes the whole way of a log with the real programs. Each step needs the one before it.
func TestProof(t *testing.T) {
	bin, err := filepath.Abs(os.Getenv("VOR_PROOF_BIN"))
	require.NoError(t, err)
	s := prepare(t)
	s.program = filepath.Join(bin, "vor")
	p := &proof{sending: s.sending(t), t: t, bin: bin}
	p.issuer.Tenant = s.stack.Tenant
	// The last of two equal names counts.
	s.env = append(s.env, "ODIN_BASE_URL="+p.issuer.Base)
	p.send, p.read = p.start(ingest, "service.ready", "ledger.begun"), p.start(query, "service.ready")
	owner, admin := p.issuer.Token(t, map[string]any{"role": "owner"}), p.issuer.Token(t, map[string]any{"role": "admin"})
	get := func(path string) map[string]any {
		t.Helper()
		status, answer := p.read.call(t, "GET", path, admin, nil)
		require.Equal(t, 200, status, answer)
		return answer
	}
	folder := t.TempDir()
	keep := func(name string, data []byte) string {
		t.Helper()
		path := filepath.Join(folder, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
		require.NoError(t, os.WriteFile(path, data, 0o600))
		return path
	}

	// Step 1.
	var vorKeys []string
	var public []record.PublicKey
	own, err := pairs{s.inside(t)}.Open(t.Context(), 1)
	require.NoError(t, err)
	for _, k := range own {
		public, vorKeys = append(public, k.Public()), append(vorKeys, "--vor-key", k.Public().ID())
	}
	receipt := func(status int, answer map[string]any) {
		t.Helper()
		require.Equal(t, 200, status, answer)
		is, _ := answer["receipt"].(map[string]any)
		header, _ := is["header"].(string)
		signed, err := base64.StdEncoding.DecodeString(header)
		require.NoError(t, err)
		_, err = record.Open(record.PrefixReceipt, signed, record.PolicyHybrid, record.KeysOf(public...))
		require.NoError(t, err, "the two keys of Vör signed the receipt")
	}
	d := p.send.device(t, owner, admin, deviceOne, 1)
	run, last := d.NewRun(t), int64(0)
	for i := range 5 {
		// The first batch also has the start of the run, each of the first four a seal, and the last one the end.
		n := 399
		if i == 0 {
			n--
		}
		d.Add(t, run, n)
		first := last + 1
		if i == 4 {
			last = d.End(t, run)
		} else {
			last = d.Seal(t, run)
		}
		status, answer, _ := p.send.post(t, owner, d.Batch(t, run, first, last))
		receipt(status, answer)
	}
	require.EqualValues(t, 2000, last)
	status, answer, _ := p.send.post(t, owner, d.InstallBatch(t, 1, 0))
	receipt(status, answer)
	fmt.Println("step 1 holds: a sender was enrolled and approved, 2,000 records came in 5 batches and the installation log after them, each with a receipt")

	// Step 2.
	var sender map[string]any
	for _, one := range get("/vor/v1/senders?state=active")["senders"].([]any) {
		sender = one.(map[string]any)
	}
	id := sender["id"].(string)
	stream := "/vor/v1/senders/" + id + "/streams/" + run
	p.until(func() bool {
		status, answer := p.read.call(t, "GET", stream+"/records?from_seq=2000", admin, nil)
		records, _ := answer["records"].([]any)
		return status == 200 && len(records) == 1
	})
	status, answer = p.read.call(t, "POST", "/vor/v1/exports", admin, map[string]any{"sender": id, "stream": run})
	require.Equal(t, 202, status, answer)
	export := "/vor/v1/exports/" + answer["id"].(string)
	p.until(func() bool {
		status, answer = p.read.call(t, "GET", export, admin, nil)
		require.NotEqual(t, "export_failed", answer["code"])
		return status == 200
	})
	files := answer["files"].([]any)
	require.Len(t, files, 2)
	records := keep(run+".jsonl", fetched(t, files[0].(map[string]any)))
	evidence := keep(run+".vor.jsonl", fetched(t, files[1].(map[string]any)))
	var senderKeys, plainKeys []string
	for _, key := range sender["key_ids"].([]any) {
		senderKeys, plainKeys = append(senderKeys, "--sender-key", key.(string)), append(plainKeys, "--key", key.(string))
	}
	code, verdict, out := p.tool("vor-verify", slices.Concat([]string{"run", records, evidence}, senderKeys, vorKeys)...)
	require.Equal(t, [2]any{0, "proven"}, [2]any{code, verdict}, out)
	code, verdict, out = p.tool("vor-verify", "run", records, evidence)
	require.Equal(t, [2]any{1, "fits together, keys not compared"}, [2]any{code, verdict}, out)
	code, _, out = p.tool("aviary-verify", append([]string{"--file", records}, plainKeys...)...)
	require.Equal(t, 0, code, out)
	fmt.Println("step 2 holds: the run was exported, vor-verify says proven with the keys and fits together without them, and aviary-verify passes it")

	// Step 3.
	lists := func() map[string]map[string]any {
		t.Helper()
		all := map[string]map[string]any{}
		for _, path := range []string{"/vor/v1/streams", stream, stream + "/records?limit=200", stream + "/records?from_seq=1900&limit=200",
			"/vor/v1/senders/" + id + "/streams/install/records"} {
			all[path] = get(path)
		}
		return all
	}
	before := lists()
	cmd := exec.CommandContext(t.Context(), s.program, "reindex")
	cmd.Env = s.env
	told, err := cmd.CombinedOutput()
	require.NoError(t, err, string(told))
	after := lists()
	for _, path := range slices.Sorted(maps.Keys(before)) {
		require.Equal(t, before[path], after[path], path)
	}
	fmt.Println("step 3 holds: the index was built again, and the same lists give the same answers")

	// Step 4.
	stored := segment.New(segment.Options{Sealed: s.stack.Blob(product), Working: s.stack.Blob(product), Sealer: s.inside(t).sealer, Clock: clock.System{}, Tenant: s.stack.Tenant})
	of := segment.Stream{Owner: sender["owner"].(string), Device: deviceOne, ID: run}
	keys, err := stored.Keys(t.Context(), of)
	require.NoError(t, err)
	require.NotEmpty(t, keys)
	require.NotEmpty(t, get(stream + "/records?content=true&limit=1")["records"])
	status, answer = p.send.call(t, "POST", "/vor/v1/acts/senders/"+id+"/streams/"+run+"/delete", owner, map[string]any{"reason": "the end of the proof"})
	require.Contains(t, []int{200, 202}, status, answer)
	p.until(func() bool {
		keys, err = stored.Keys(t.Context(), of)
		require.NoError(t, err)
		return len(keys) == 0
	})
	status, answer = p.read.call(t, "GET", stream+"/records?content=true", admin, nil)
	require.Equal(t, [2]any{410, "stream_deleted"}, [2]any{status, answer["code"]})
	for key, data := range p.stored(t) {
		if name, ok := strings.CutPrefix(key, ledger.Folder); ok {
			keep(filepath.Join("ledger", name), data)
		}
	}
	code, verdict, out = p.tool("vor-verify", append([]string{"ledger", filepath.Join(folder, "ledger")}, vorKeys...)...)
	require.Equal(t, 0, code, out)
	require.Contains(t, out, "a tombstone ends the records 1 to 2000 of the stream "+run, verdict)
	fmt.Println("step 4 holds: the run was deleted, its content cannot be read, and vor-verify passes the whole ledger and names the tombstone")
}
