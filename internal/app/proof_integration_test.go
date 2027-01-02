//go:build integration && proof

package app

import (
	"crypto/sha512"
	"encoding/base64"
	"fmt"
	"maps"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/segment"
)

// tool runs a program that was built beside vor, and gives its exit code and the last line that it said.
func (p *programs) tool(t *testing.T, name string, args ...string) (int, string, string) {
	t.Helper()
	out, err := exec.CommandContext(t.Context(), filepath.Join(p.bin, name), args...).CombinedOutput()
	code := 0
	if err != nil {
		var exit *exec.ExitError
		require.ErrorAs(t, err, &exit)
		code = exit.ExitCode()
	}
	all := strings.Split(strings.TrimSpace(string(out)), "\n")
	return code, all[len(all)-1], string(out)
}

// TestProof goes the whole way of a log with the real programs. Each step needs the one before it.
func TestProof(t *testing.T) {
	p := prepared(t, "vor")
	send, read := p.start(t, ingest, "service.ready", "ledger.begun"), p.start(t, query, "service.ready")
	owner, admin := p.issuer.Token(t, map[string]any{"role": "owner"}), p.issuer.Token(t, map[string]any{"role": "admin"})
	get := func(path string) map[string]any {
		t.Helper()
		status, answer := read.call(t, "GET", path, admin, nil)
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

	// exported waits until the index has the last record of a run, takes the run out, and gives the two files.
	exported := func(id, run string, last int64) (records, evidence string) {
		t.Helper()
		until(t, func() bool {
			status, answer := read.call(t, "GET", fmt.Sprintf("/vor/v1/senders/%s/streams/%s/records?from_seq=%d", id, run, last), admin, nil)
			records, _ := answer["records"].([]any)
			return status == 200 && len(records) == 1
		})
		status, answer := read.call(t, "POST", "/vor/v1/exports", admin, map[string]any{"sender": id, "stream": run})
		require.Equal(t, 202, status, answer)
		export := "/vor/v1/exports/" + answer["id"].(string)
		until(t, func() bool {
			status, answer = read.call(t, "GET", export, admin, nil)
			require.NotEqual(t, "export_failed", answer["code"])
			return status == 200
		})
		files := answer["files"].([]any)
		require.Len(t, files, 2)
		return keep(run+".jsonl", fetched(t, files[0].(map[string]any))), keep(run+".vor.jsonl", fetched(t, files[1].(map[string]any)))
	}

	// Step 1.
	var vorKeys []string
	var public []record.PublicKey
	own, err := pairs{p.inside(t)}.Open(t.Context(), 1)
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
	d := send.device(t, owner, admin, deviceOne, 1)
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
		status, answer, _ := send.post(t, owner, d.Batch(t, run, first, last))
		receipt(status, answer)
	}
	require.EqualValues(t, 2000, last)
	status, answer, _ := send.post(t, owner, d.InstallBatch(t, 1, 0))
	receipt(status, answer)
	fmt.Println("step 1 holds: a sender was enrolled and approved, 2,000 records came in 5 batches and the installation log after them, each with a receipt")

	// Step 2.
	var sender map[string]any
	for _, one := range get("/vor/v1/senders?state=active")["senders"].([]any) {
		sender = one.(map[string]any)
	}
	id := sender["id"].(string)
	stream := "/vor/v1/senders/" + id + "/streams/" + run
	records, evidence := exported(id, run, 2000)
	var senderKeys, plainKeys []string
	for _, key := range sender["key_ids"].([]any) {
		senderKeys, plainKeys = append(senderKeys, "--sender-key", key.(string)), append(plainKeys, "--key", key.(string))
	}
	code, verdict, out := p.tool(t, "vor-verify", slices.Concat([]string{"run", records, evidence}, senderKeys, vorKeys)...)
	require.Equal(t, [2]any{0, "proven"}, [2]any{code, verdict}, out)
	code, verdict, out = p.tool(t, "vor-verify", "run", records, evidence)
	require.Equal(t, [2]any{1, "fits together, keys not compared"}, [2]any{code, verdict}, out)
	code, _, out = p.tool(t, "aviary-verify", append([]string{"--file", records}, plainKeys...)...)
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
	cmd := exec.CommandContext(t.Context(), p.program, "reindex")
	cmd.Env = p.env
	told, err := cmd.CombinedOutput()
	require.NoError(t, err, string(told))
	after := lists()
	for _, path := range slices.Sorted(maps.Keys(before)) {
		require.Equal(t, before[path], after[path], path)
	}
	fmt.Println("step 3 holds: the index was built again, and the same lists give the same answers")

	// Step 4.
	stored := segment.New(segment.Options{Sealed: p.stack.Blob(product), Working: p.stack.Blob(product), Sealer: p.inside(t).sealer, Clock: clock.System{}, Tenant: p.stack.Tenant})
	of := segment.Stream{Owner: sender["owner"].(string), Device: deviceOne, ID: run}
	keys, err := stored.Keys(t.Context(), of)
	require.NoError(t, err)
	require.NotEmpty(t, keys)
	require.NotEmpty(t, get(stream + "/records?content=true&limit=1")["records"])
	status, answer = send.call(t, "POST", "/vor/v1/acts/senders/"+id+"/streams/"+run+"/delete", owner, map[string]any{"reason": "the end of the proof"})
	require.Contains(t, []int{200, 202}, status, answer)
	until(t, func() bool {
		keys, err = stored.Keys(t.Context(), of)
		require.NoError(t, err)
		return len(keys) == 0
	})
	status, answer = read.call(t, "GET", stream+"/records?content=true", admin, nil)
	require.Equal(t, [2]any{410, "stream_deleted"}, [2]any{status, answer["code"]})
	for key, data := range p.stored(t) {
		if name, ok := strings.CutPrefix(key, ledger.Folder); ok {
			keep(filepath.Join("ledger", name), data)
		}
	}
	code, verdict, out = p.tool(t, "vor-verify", append([]string{"ledger", filepath.Join(folder, "ledger")}, vorKeys...)...)
	require.Equal(t, 0, code, out)
	require.Contains(t, out, "a tombstone ends the records 1 to 2000 of the stream "+run, verdict)
	fmt.Println("step 4 holds: the run was deleted, its content cannot be read, and vor-verify passes the whole ledger and names the tombstone")

	// Step 5.
	piped := send.piped(t, owner)
	piped.program = filepath.Join(p.bin, "vor-send")
	// An installation has one address in front of both services.
	reads, err := url.Parse(read.url)
	require.NoError(t, err)
	piped.keys = httputil.NewSingleHostReverseProxy(reads)
	device := piped.enrolled(t, admin)
	// The last line is the end of a run, with the digest of the journal that the run kept.
	journal := []byte("{\"step\":1}\n")
	sum := sha512.Sum384(journal)
	ends := fmt.Sprintf(`{"action":"run.ended","source_id":"1000","attrs":{"run":"run_a","part":1,"end":"done","journal_digest":"sha384:%x"}}`+"\n", sum)
	out, code = piped.run(t, "run", acts(1, 999)+ends, append([]string{"--source", "billing"}, vorKeys...)...)
	require.Zero(t, code, out)
	piped.held(t, device, 1000)
	_, run, _ = piped.written(t)
	for _, one := range get("/vor/v1/senders?state=active")["senders"].([]any) {
		if is := one.(map[string]any); is["device_id"] == device {
			sender = is
		}
	}
	require.Equal(t, device, sender["device_id"])
	records, evidence = exported(sender["id"].(string), run, 1000)
	senderKeys = nil
	for _, key := range sender["key_ids"].([]any) {
		senderKeys = append(senderKeys, "--sender-key", key.(string))
	}
	code, verdict, out = p.tool(t, "vor-verify", slices.Concat([]string{"run", records, evidence}, senderKeys, vorKeys)...)
	require.Equal(t, [2]any{0, "proven"}, [2]any{code, verdict}, out)
	files := slices.Concat([]string{"run", records, evidence}, senderKeys, vorKeys)
	code, verdict, out = p.tool(t, "vor-verify", append(files, "--journal", keep("journal", journal))...)
	require.Equal(t, [2]any{0, "proven"}, [2]any{code, verdict}, out)
	code, verdict, out = p.tool(t, "vor-verify", append(files, "--journal", keep("journal", append(journal, '\n')), "--of", "run_a")...)
	require.Equal(t, 1, code, out)
	require.Contains(t, out, "changed: at the end of part 1 of run_a", verdict)
	fmt.Println("step 5 holds: 1,000 lines piped into vor-send came with receipts of both keys, vor-verify says proven, and it finds a changed journal")
}
