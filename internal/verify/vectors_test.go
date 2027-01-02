package verify_test

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/apitest"
	"github.com/iRavenIO/vor/internal/verify"
)

// vectors is the folder of the fixed files: a small ledger, a run taken out of it, and the ids of the keys. They are
// written again only by a person, with VOR_WRITE_VECTORS=1, when a form changes.
const vectors = "../../testdata/format"

const (
	person = "vp_01mb9z2947m7qcqtk1n3gpzfy5"
	sender = "snd_01MB9Z2947M7QCQTK1N3GPZFY5"
	older  = "run_01MB9Z2947M7QCQTK1N3GPZFY4"
)

// concerning shows of the book what an evidence file of Vör shows: the entries about the sender or the stream, and
// those that begin an epoch.
func (b *book) concerning(device, stream string) *evidence {
	all := b.evidence(device, stream)
	out := &evidence{first: all.first, head: all.head}
	for _, s := range all.blocks {
		var lines []string
		for _, line := range s.Entries {
			e, err := verify.ReadEntry([]byte(line))
			require.NoError(b.t, err)
			of, _ := e.Value.Get("stream").Text()
			dev, _ := e.Value.Get("device_id").Text()
			if e.Kind == "epoch" || (dev == device && (of == "" || of == stream || of == record.StreamInstall)) {
				lines = append(lines, line)
			}
		}
		if len(lines) > 0 {
			s.Entries = lines
			out.blocks = append(out.blocks, s)
		}
	}
	return out
}

func writeVectors(t *testing.T) {
	t.Helper()
	s := newSending(t, true)
	actor := entry(text("kind", "person"), text("ref", person))
	who, commit := opening(t, person, "Anna Example")
	name := func(first, last int64) string {
		return fmt.Sprintf("seg/%s/%s/%012d-%012d-%s.seg", device, s.run, first, last, record.HashOf(s.lines[last-1]).String()[7:23])
	}
	segment := func(first, last int64) record.Value {
		return entry(text("kind", "segment"), text("device_id", device), text("stream", s.run), whole("first", first), whole("last", last),
			text("head", record.HashOf(s.lines[last-1]).String()), text("object", name(first, last)),
			text("object_hash", record.HashOf([]byte(name(first, last))).String()), text("plain_hash", record.HashOf(joinLines(s.lines[first-1:last])).String()),
			text("key", fmt.Sprintf("key/%s/%s/000001.key", device, s.run)), whole("seal_seq", last), whole("seal_ts", begun.UnixMicro()))
	}
	b := newBook(t, vorSeed)
	b.add(entry(text("kind", "person"), text("ref", person), text("commit", commit)))
	b.add(entry(text("kind", "sender"), text("act", "enrolled"), text("id", sender), text("device_id", device), record.Field("by", actor),
		text("owner", person), text("sort", "device"), record.Field("keys", keysValue(s.d.Signers)),
		text("statement", statement(t, s.d.Signers, s.d.Signers...))))
	b.add(entry(text("kind", "sender"), text("act", "approved"), text("id", sender), text("device_id", device), record.Field("by", actor)))
	b.add(segment(1, 2), entry(text("kind", "segment"), text("device_id", device), text("stream", older), whole("first", 1), whole("last", 3),
		text("head", record.HashOf([]byte("an older run")).String())))
	b.add(entry(text("kind", "idle")), entry(text("kind", "witness"), text("of", "a kind that a later version writes")))
	b.add(segment(3, s.last))
	b.add(entry(text("kind", "tombstone"), text("device_id", device), text("stream", older), whole("first", 1), whole("last", 3),
		text("cause", "request"), record.Field("by", actor)))
	run := s.file(t, s.lines)
	b.add(entry(text("kind", "export"), text("id", "vxp_01MB9Z2947M7QCQTK1N3GPZFY5"), text("device_id", device), text("stream", s.run),
		text("file_sha384", "sha384:"+record.DigestOf(run).SHA384), record.Field("by", actor)))

	put := func(name string, data []byte) {
		path := filepath.Join(vectors, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, data, 0o644))
	}
	require.NoError(t, os.RemoveAll(vectors))
	for i, file := range b.files() {
		put(fmt.Sprintf("ledger/%012d.jsonl", i+1), file)
	}
	put("run.jsonl", run)
	put("run.vor.jsonl", b.concerning(device, s.run).bytes(t))
	put("who.jsonl", who)
	keys, err := json.MarshalIndent(map[string]any{"run": s.run, "device_id": device, "sender_keys": idsOf(s.d.Signers), "vor_keys": idsOf(b.sign)}, "", "  ")
	require.NoError(t, err)
	put("keys.json", append(keys, '\n'))
	// Two headers of block 3, which the same keys signed over two blocks.
	other := newBook(t, vorSeed)
	other.add(entry(text("kind", "person"), text("ref", person), text("commit", commit)))
	other.add(entry(text("kind", "idle")))
	put("split/a.txt", []byte(base64.StdEncoding.EncodeToString(b.pages[2].signed)+"\n"))
	put("split/b.txt", []byte(base64.StdEncoding.EncodeToString(other.pages[2].signed)+"\n"))
}

// fixed reads the fixed files.
type fixed struct {
	Run        string   `json:"run"`
	Device     string   `json:"device_id"`
	SenderKeys []string `json:"sender_keys"`
	VorKeys    []string `json:"vor_keys"`
	blocks     [][]byte
	run, ev    []byte
	who        verify.Who
}

func readVectors(t *testing.T) fixed {
	t.Helper()
	read := func(name string) []byte {
		data, err := os.ReadFile(filepath.Join(vectors, name))
		require.NoError(t, err)
		return data
	}
	var f fixed
	require.NoError(t, json.Unmarshal(read("keys.json"), &f))
	names, err := filepath.Glob(filepath.Join(vectors, "ledger", "*.jsonl"))
	require.NoError(t, err)
	for _, name := range names {
		data, err := os.ReadFile(name)
		require.NoError(t, err)
		f.blocks = append(f.blocks, data)
	}
	f.run, f.ev = read("run.jsonl"), read("run.vor.jsonl")
	f.who, err = verify.ReadWho(read("who.jsonl"))
	require.NoError(t, err)
	return f
}

func TestVectors(t *testing.T) {
	if os.Getenv("VOR_WRITE_VECTORS") != "" {
		writeVectors(t)
	}
	f := readVectors(t)
	require.Len(t, f.blocks, 9)

	r, err := verify.CheckRun(verify.RunFiles{Run: f.run, Evidence: f.ev, SenderKeys: f.SenderKeys, VorKeys: f.VorKeys, Who: f.who})
	require.NoError(t, err)
	require.Equal(t, verify.Proven, r.State, r.Verdict())
	r, err = verify.CheckRun(verify.RunFiles{Run: f.run, Evidence: f.ev})
	require.NoError(t, err)
	require.Equal(t, verify.FitsTogether, r.State, r.Verdict())
	// The keys of Vör are not those of the sender.
	r, err = verify.CheckRun(verify.RunFiles{Run: f.run, Evidence: f.ev, SenderKeys: f.VorKeys, VorKeys: f.VorKeys})
	require.NoError(t, err)
	require.Equal(t, verify.FaultKeys, r.Fault.Kind)

	r, err = verify.CheckLedger(f.blocks, f.VorKeys, f.who)
	require.NoError(t, err)
	require.Equal(t, verify.Proven, r.State, r.Verdict())
	require.Contains(t, r.Said, "block 8 of 2027-01-02 10:08:00 UTC: a tombstone ends the records 1 to 3 of the stream "+older+" of device "+
		device+` (request), by person "Anna Example" (`+person+")")
	require.Contains(t, r.Said, `entries of the kind "witness", which this version does not know: 1`)
	r, err = verify.CheckLedger(f.blocks, f.VorKeys, nil)
	require.NoError(t, err)
	require.Contains(t, r.Said, "block 8 of 2027-01-02 10:08:00 UTC: a tombstone ends the records 1 to 3 of the stream "+older+" of device "+
		device+" (request), by actor not opened ("+person+")")

	// The fixed files were made by the sender of the tests.
	require.Equal(t, device, f.Device)
	require.Equal(t, idsOf(apitest.SignersOf(t, senderSeed)), f.SenderKeys)
	require.Equal(t, idsOf(apitest.SignersOf(t, vorSeed)), f.VorKeys)
}
