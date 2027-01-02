package export

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/vor/internal/apitest"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/verify"
)

const (
	device = "0192f0c4-0000-7000-8000-000000000009"
	other  = "0192f0c4-0000-7000-8000-00000000000a"
)

var made = time.Date(2027, 1, 2, 10, 0, 0, 0, time.UTC)

// held is a run of a test device as Vör holds it.
func held(t *testing.T, ended bool) (*apitest.Sender, verify.Run, []record.PublicKey, [][]byte) {
	t.Helper()
	d := apitest.NewSender(t, device, 3)
	run := d.NewRun(t)
	d.Add(t, run, 4)
	last := d.Seal(t, run)
	if ended {
		last = d.End(t, run)
	}
	lines, seals := d.Lines(t, run, 1, last)
	entries, installSeals := d.Entries(t, 1, 0)
	var keys []record.PublicKey
	for _, signer := range d.Signers {
		keys = append(keys, signer.Public())
	}
	return d, verify.Run{RunID: run, DeviceID: device, Seals: append(seals, installSeals...), Install: entries, Keys: d.Keys(),
		Policy: record.PolicyHybrid}, keys, lines
}

func idsOf(keys []record.PublicKey) (out []string) {
	for _, k := range keys {
		out = append(out, k.ID())
	}
	return out
}

// An ended run is written without force, and the reader of the log format trusts the file under the keys of the sender.
func TestRunFile_AnEndedRun(t *testing.T) {
	_, run, keys, lines := held(t, true)
	var file bytes.Buffer
	ended, err := RunFile(&file, run, keys, lines, made)
	require.NoError(t, err)
	require.True(t, ended)
	x, err := record.ReadExport(file.Bytes())
	require.NoError(t, err)
	verdict, trusted := x.Trusted(record.PolicyHybrid, run.RunID, idsOf(keys)...)
	require.True(t, trusted, "%v", verdict.Faults)
	require.Equal(t, len(lines), verdict.Records)
	// The records are the stored bytes, byte for byte.
	at := 0
	for line := range x.Lines() {
		require.Equal(t, string(lines[at]), string(line))
		at++
	}
	require.Equal(t, len(lines), at)
	header := strings.SplitN(file.String(), "\n", 2)[0]
	require.Contains(t, header, `"live":false`)
	require.Contains(t, header, `"verified_at":"2027-01-02T10:00:00Z"`)
	require.NotContains(t, header, "faults")
}

// A run without an end is written as a live one. The file is checked as an ended run, so its only fault is that.
func TestRunFile_ALiveRun(t *testing.T) {
	_, run, keys, lines := held(t, false)
	var file bytes.Buffer
	ended, err := RunFile(&file, run, keys, lines, made)
	require.NoError(t, err)
	require.False(t, ended)
	require.Contains(t, strings.SplitN(file.String(), "\n", 2)[0], `"live":true`)
	x, err := record.ReadExport(file.Bytes())
	require.NoError(t, err)
	require.True(t, x.KeysAre(idsOf(keys)...))
	verdict := x.Verify(record.PolicyHybrid)
	require.Len(t, verdict.Faults, 1, "%v", verdict.Faults)
	require.Equal(t, record.FaultNotEnded, verdict.Faults[0].Kind)
}

// A run with a fault is written too, and the header names the fault.
func TestRunFile_AFaultyRun(t *testing.T) {
	_, run, keys, lines := held(t, true)
	lines[1] = append([]byte{}, lines[1]...)
	lines[1][len(lines[1])-3] ^= 1
	var file bytes.Buffer
	ended, err := RunFile(&file, run, keys, lines, made)
	require.NoError(t, err)
	require.True(t, ended)
	require.Contains(t, strings.SplitN(file.String(), "\n", 2)[0], `"faults":[`)
	x, err := record.ReadExport(file.Bytes())
	require.NoError(t, err)
	require.NotEmpty(t, x.Verify(record.PolicyHybrid).Faults)
}

// Aviary's own program accepts the file. It is built from the module that go.mod pins.
func TestRunFile_AviaryVerifyAcceptsIt(t *testing.T) {
	if testing.Short() {
		t.Skip("builds a program")
	}
	_, run, keys, lines := held(t, true)
	folder := t.TempDir()
	file, err := os.Create(filepath.Join(folder, run.RunID+".jsonl"))
	require.NoError(t, err)
	_, err = RunFile(file, run, keys, lines, made)
	require.NoError(t, err)
	require.NoError(t, file.Close())
	program := filepath.Join(folder, "aviary-verify")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", program, "github.com/iRavenIO/aviary/go/record/cmd/aviary-verify")
	build.Env = append(os.Environ(), "GOWORK=off")
	out, err := build.CombinedOutput()
	require.NoError(t, err, string(out))
	args := []string{}
	for _, id := range idsOf(keys) {
		args = append(args, "--key", id)
	}
	out, err = exec.CommandContext(t.Context(), program, append(args, "--file", file.Name())...).CombinedOutput()
	require.NoError(t, err, string(out))
	t.Log(string(out))
}

func entry(t *testing.T, members ...record.Member) ledger.Entry {
	t.Helper()
	e, err := ledger.NewEntry(record.ObjectValue(members...))
	require.NoError(t, err)
	return e
}

func text(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }

func TestEvidence(t *testing.T) {
	const run = "run_01JABCDEFGHJKMNPQRSTVWXYZ0"
	block := func(n int64, entries ...ledger.Entry) *ledger.Block {
		return &ledger.Block{Header: ledger.Header{N: n}, Signed: []byte("signed header " + string(rune('0'+n))), Entries: entries}
	}
	epoch := entry(t, text("kind", "epoch"))
	older := entry(t, text("kind", "epoch"), text("reason", "first"))
	enrolled := entry(t, text("kind", "sender"), text("device_id", device))
	segment := entry(t, text("kind", "segment"), text("device_id", device), text("stream", run))
	install := entry(t, text("kind", "segment"), text("device_id", device), text("stream", record.StreamInstall))
	another := entry(t, text("kind", "segment"), text("device_id", device), text("stream", "run_01JABCDEFGHJKMNPQRSTVWXYZ1"))
	foreign := entry(t, text("kind", "segment"), text("device_id", other), text("stream", run))
	blocks := []*ledger.Block{block(1, older), block(2, epoch, foreign), block(3, enrolled, foreign), block(4, another), block(5, epoch),
		block(6, install, segment), block(7, foreign)}

	var file bytes.Buffer
	about := About{Origin: "https://odin.example", Tenant: "t1", Device: device, Stream: run, Made: made}
	require.NoError(t, Evidence(&file, about, blocks, blocks[6]))
	var lines []map[string]any
	scan := bufio.NewScanner(&file)
	for scan.Scan() {
		var line map[string]any
		require.NoError(t, json.Unmarshal(scan.Bytes(), &line))
		lines = append(lines, line)
	}
	require.Len(t, lines, 6)
	require.Equal(t, map[string]any{"schema": "vor-evidence/v1", "origin": "https://odin.example", "tenant": "t1", "device_id": device,
		"stream": run, "made_at": "2027-01-02T10:00:00Z"}, lines[0])
	signed := func(n int) string { return base64.StdEncoding.EncodeToString(blocks[n-1].Signed) }
	// First the block that began the epoch of the first block that concerns the run: its keys signed that block. Only
	// its epoch line is shown, and the epoch before it is left out.
	require.Equal(t, map[string]any{"header": signed(2), "entry_hashes": []any{epoch.Hash.String(), foreign.Hash.String()},
		"entries": []any{string(epoch.Line)}}, lines[1])
	// The block of the enrolment, with every hash and only the line of this sender.
	require.Equal(t, map[string]any{"header": signed(3), "entry_hashes": []any{enrolled.Hash.String(), foreign.Hash.String()},
		"entries": []any{string(enrolled.Line)}}, lines[2])
	// The epoch after it, and the block with the segments of the run and of the installation log. The blocks of another
	// run and of another sender are left out.
	require.Equal(t, map[string]any{"header": signed(5), "entry_hashes": []any{epoch.Hash.String()}, "entries": []any{string(epoch.Line)}}, lines[3])
	require.Equal(t, map[string]any{"header": signed(6), "entry_hashes": []any{install.Hash.String(), segment.Hash.String()},
		"entries": []any{string(install.Line), string(segment.Line)}}, lines[4])
	require.Equal(t, map[string]any{"head": signed(7)}, lines[5])

	require.Error(t, Evidence(io.Discard, about, nil, nil))
}

func TestTar(t *testing.T) {
	bodies := map[string]string{"ledger/000000000001.jsonl": strings.Repeat("a", 700), "ledger/000000000002.jsonl": "b", "ledger/000000000003.jsonl": strings.Repeat("c", 512)}
	var objects []blob.Object
	for _, key := range []string{"ledger/000000000001.jsonl", "ledger/000000000002.jsonl", "ledger/000000000003.jsonl"} {
		objects = append(objects, blob.Object{Key: key, Size: int64(len(bodies[key])), Modified: made})
	}
	get := func(_ context.Context, key string) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader(bodies[key])), nil
	}
	var file bytes.Buffer
	require.NoError(t, Tar(t.Context(), &file, objects, get))
	require.EqualValues(t, TarSize(objects), file.Len())
	require.EqualValues(t, 1024, TarSize(nil))
	in := tar.NewReader(&file)
	for _, o := range objects {
		h, err := in.Next()
		require.NoError(t, err)
		require.Equal(t, o.Key, h.Name)
		body, err := io.ReadAll(in)
		require.NoError(t, err)
		require.Equal(t, bodies[o.Key], string(body))
	}
	_, err := in.Next()
	require.ErrorIs(t, err, io.EOF)

	// An object that is longer or shorter than its list says, or that is gone.
	for _, size := range []int64{0, 2} {
		wrong := []blob.Object{{Key: "ledger/000000000002.jsonl", Size: size}}
		require.Error(t, Tar(t.Context(), io.Discard, wrong, get))
	}
	away := errors.New("away")
	require.ErrorIs(t, Tar(t.Context(), io.Discard, objects, func(context.Context, string) (io.ReadCloser, error) { return nil, away }), away)
}
