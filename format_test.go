package vor

// A second verifier, written from docs/format.md alone. It shares no code with internal/verify: it reads the fixed files
// of testdata/format with the standard library, and takes from the package of the log only what checks a signature and
// a run file. When it and vor-verify agree on the files, the description is enough to write a verifier.

import (
	"bytes"
	"crypto/sha512"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
)

const formatFiles = "testdata/format"

// leaf is the hash of a line: SHA-384 over a zero byte and then the bytes.
func leaf(data []byte) [sha512.Size384]byte {
	return sha512.Sum384(append([]byte{0}, data...))
}

func sha384(data []byte) string {
	sum := leaf(data)
	return "sha384:" + hex.EncodeToString(sum[:])
}

// secondHeader is the signed line of a block.
type secondHeader struct {
	At      int64  `json:"at"`
	Count   int    `json:"count"`
	Entries string `json:"entries"`
	Epoch   int64  `json:"epoch"`
	N       int64  `json:"n"`
	Origin  string `json:"origin"`
	Prev    string `json:"prev"`
	Schema  string `json:"schema"`
	Tenant  string `json:"tenant"`
}

// secondEntry has the members of the entries that the second verifier reads.
type secondEntry struct {
	Kind   string `json:"kind"`
	Device string `json:"device_id"`
	Stream string `json:"stream"`
	First  int64  `json:"first"`
	Last   int64  `json:"last"`
	Head   string `json:"head"`
	Keys   []struct {
		Alg    string `json:"alg"`
		ID     string `json:"key_id"`
		Public string `json:"public_key"`
	} `json:"keys"`
}

// formatSet is what somebody holds who wants to check: the files, and the ids of the keys from somewhere else.
type formatSet struct {
	Run        string   `json:"run"`
	Device     string   `json:"device_id"`
	SenderKeys []string `json:"sender_keys"`
	VorKeys    []string `json:"vor_keys"`
	blocks     [][]byte
	runFile    []byte
}

func readFormat(t *testing.T) formatSet {
	t.Helper()
	var set formatSet
	data, err := os.ReadFile(filepath.Join(formatFiles, "keys.json"))
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &set))
	names, err := filepath.Glob(filepath.Join(formatFiles, "ledger", "*.jsonl"))
	require.NoError(t, err)
	sort.Strings(names)
	for _, name := range names {
		data, err := os.ReadFile(name)
		require.NoError(t, err)
		set.blocks = append(set.blocks, data)
	}
	set.runFile, err = os.ReadFile(filepath.Join(formatFiles, "run.jsonl"))
	require.NoError(t, err)
	return set
}

// headerHash is the hash that the next block names: over the header line without its member "signatures".
func headerHash(line []byte) (string, error) {
	from := bytes.Index(line, []byte(`,"signatures":[`))
	if from < 0 {
		return "", errors.New("a header has no signatures")
	}
	to := bytes.IndexByte(line[from:], ']')
	if to < 0 {
		return "", errors.New("the signatures of a header do not end")
	}
	return sha384(append(bytes.Clone(line[:from]), line[from+to+1:]...)), nil
}

// second checks the ledger and the run against it, and gives the first thing that is wrong.
func second(set formatSet) error {
	var keys record.Keys
	var before *secondHeader
	prev := "sha384:" + hex.EncodeToString(make([]byte, 48))
	type part struct {
		first, last int64
		head        string
	}
	var parts []part
	for i, block := range set.blocks {
		if len(block) == 0 || block[len(block)-1] != '\n' {
			return fmt.Errorf("block %d does not end with a line feed", i+1)
		}
		lines := bytes.Split(block[:len(block)-1], []byte{'\n'})
		var h secondHeader
		decoder := json.NewDecoder(bytes.NewReader(lines[0]))
		if err := decoder.Decode(&h); err != nil {
			return fmt.Errorf("block %d: %w", i+1, err)
		}
		var joined []byte
		var entries []secondEntry
		for _, line := range lines[1:] {
			sum := leaf(line)
			joined = append(joined, sum[:]...)
			var e secondEntry
			if err := json.Unmarshal(line, &e); err != nil || e.Kind == "" {
				return fmt.Errorf("block %d: an entry is no object with a kind", i+1)
			}
			entries = append(entries, e)
		}
		// The keys of Vör come with the first block. Only those whose ids were given count.
		if i == 0 {
			if len(entries) == 0 || entries[0].Kind != "epoch" {
				return errors.New("block 1 does not begin with an epoch")
			}
			var given []record.PublicKey
			for _, k := range entries[0].Keys {
				raw, err := base64.StdEncoding.DecodeString(k.Public)
				if err != nil {
					return err
				}
				key, err := record.NewPublicKey(k.Alg, raw)
				if err != nil || key.ID() != k.ID {
					return errors.New("a key of the epoch is not the key of its id")
				}
				if slices.Contains(set.VorKeys, k.ID) {
					given = append(given, key)
				}
			}
			keys = record.KeysOf(given...)
		}
		if _, err := record.Open(record.PrefixReceipt, lines[0], record.PolicyHybrid, keys); err != nil {
			return fmt.Errorf("block %d: the header is not signed by the keys of Vör: %w", i+1, err)
		}
		hash, err := headerHash(lines[0])
		if err != nil {
			return fmt.Errorf("block %d: %w", i+1, err)
		}
		switch {
		case h.Schema != "vor-receipt/v1" || h.Epoch != 1:
			return fmt.Errorf("block %d: another schema or epoch", i+1)
		case h.N != int64(i+1) || h.Prev != prev:
			return fmt.Errorf("block %d does not follow the one before it", i+1)
		case h.Count != len(entries) || h.Entries != sha384(joined):
			return fmt.Errorf("block %d: the entries are not those of the header", i+1)
		case before != nil && (h.At < before.At || h.Origin != before.Origin || h.Tenant != before.Tenant):
			return fmt.Errorf("block %d: the time goes back, or the installation is another one", i+1)
		}
		before, prev = &h, hash
		for _, e := range entries {
			if e.Kind == "segment" && e.Device == set.Device && e.Stream == set.Run {
				parts = append(parts, part{e.First, e.Last, e.Head})
			}
		}
	}

	// The run: the log's own check with the sender's keys, and the segments of the ledger over its records.
	x, err := record.ReadExport(set.runFile)
	if err != nil {
		return err
	}
	if verdict := x.Verify(record.PolicyHybrid); !verdict.Passed() {
		return fmt.Errorf("the run file has a fault: %v", verdict.Faults)
	}
	if x.RunID != set.Run || x.DeviceID != set.Device || !x.KeysAre(set.SenderKeys...) {
		return errors.New("the run file is of another run, or has other keys")
	}
	var first struct {
		Records int64 `json:"records"`
	}
	lines := bytes.Split(set.runFile, []byte{'\n'})
	if err := json.Unmarshal(lines[0], &first); err != nil || int64(len(lines)) < first.Records+1 {
		return errors.New("the run file has fewer records than it says")
	}
	next := int64(1)
	for _, p := range parts {
		if p.first != next || p.last < p.first || p.last > first.Records {
			return fmt.Errorf("the segments do not cover record %d", next)
		}
		if sha384(lines[p.last]) != p.head {
			return fmt.Errorf("record %d is not the one that the ledger names", p.last)
		}
		next = p.last + 1
	}
	if next != first.Records+1 {
		return fmt.Errorf("the segments end at record %d of %d", next-1, first.Records)
	}
	return nil
}

func TestFormat_ASecondVerifierPassesTheFixedFiles(t *testing.T) {
	set := readFormat(t)
	require.NoError(t, second(set))

	// Without the ids of the true keys nothing is signed.
	other := set
	other.VorKeys = set.SenderKeys
	require.Error(t, second(other))
	other = set
	other.SenderKeys = set.VorKeys
	require.Error(t, second(other))
}

func TestFormat_ASecondVerifierFailsOnAChangedByte(t *testing.T) {
	set := readFormat(t)
	tried := 0
	// Every block, at places spread over the header and the entries.
	for i, block := range set.blocks {
		for at := i * 7 % 389; at < len(block); at += 389 {
			changed := set
			changed.blocks = slices.Clone(set.blocks)
			changed.blocks[i] = bytes.Clone(block)
			changed.blocks[i][at] ^= 1
			require.Error(t, second(changed), "block %d, byte %d", i+1, at)
			tried++
		}
	}
	// The records of the run file.
	lines := bytes.Split(set.runFile, []byte{'\n'})
	from := len(lines[0]) + 1
	to := from
	for _, line := range lines[1:8] {
		to += len(line) + 1
	}
	for at := from; at < to; at += 97 {
		changed := set
		changed.runFile = bytes.Clone(set.runFile)
		changed.runFile[at] ^= 1
		require.Error(t, second(changed), "run file, byte %d", at)
		tried++
	}
	require.Greater(t, tried, 100)
}
