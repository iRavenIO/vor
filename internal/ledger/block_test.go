package ledger

import (
	"bytes"
	"crypto/sha512"
	"encoding/hex"
	"encoding/json"
	"os"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
)

// The vectors hold the form of a block under the schema vor-receipt/v1. A change of them is a change of what is stored.
type vector struct {
	File    string `json:"file"`
	N       int64  `json:"n"`
	Header  string `json:"header"`
	Hash    string `json:"hash"`
	Prev    string `json:"prev"`
	Entries string `json:"entries"`
}

func vectors(t testing.TB) []vector {
	t.Helper()
	b, err := os.ReadFile("testdata/vectors.json")
	require.NoError(t, err)
	var out []vector
	require.NoError(t, json.Unmarshal(b, &out))
	require.Len(t, out, 2)
	return out
}

func TestVectors_StoredBlocksAreRead(t *testing.T) {
	var last *Block
	for _, v := range vectors(t) {
		data, err := os.ReadFile("testdata/" + v.File)
		require.NoError(t, err)
		b, err := OpenBlock(v.N, data, testKeys(t))
		require.NoError(t, err)
		require.Equal(t, v.Hash, b.Hash.String())
		require.Equal(t, v.Prev, b.Prev.String())
		require.Equal(t, v.Entries, b.Header.Entries.String())
		// Any tool for SHA-384 gives the same: one zero byte, then the header without its signatures.
		plain := sha512.Sum384(append([]byte{0}, v.Header...))
		require.Equal(t, v.Hash, "sha384:"+hex.EncodeToString(plain[:]))
		if last != nil {
			require.NoError(t, b.Follows(last.Header, last.Hash))
		}
		last = b
	}
}

func TestVectors_TheSameBytesAreWritten(t *testing.T) {
	first, err := firstEntry(testSigners(t))
	require.NoError(t, err)
	one, err := NewEntry(rawNote("one"))
	require.NoError(t, err)
	two, err := NewEntry(rawNote("two"))
	require.NoError(t, err)
	h := Header{At: start.UnixMicro(), Epoch: 1, N: 1, Origin: "https://odin.test", Tenant: "tnt_one", Senders: record.HashOf([]byte("[]"))}
	for i, entries := range [][]Entry{{first}, {one, two}} {
		v := vectors(t)[i]
		data, err := seal(h, entries, testSigners(t))
		require.NoError(t, err)
		signed, rest, err := firstLine(data)
		require.NoError(t, err)
		body, err := record.Open(record.PrefixReceipt, signed, record.PolicyHybrid, testKeys(t))
		require.NoError(t, err)
		text, err := body.Canonical()
		require.NoError(t, err)
		require.Equal(t, v.Header, string(text))
		// All but the signatures, which hold chance, are the bytes of the stored block.
		stored, err := os.ReadFile("testdata/" + v.File)
		require.NoError(t, err)
		_, storedRest, err := firstLine(stored)
		require.NoError(t, err)
		require.Equal(t, string(storedRest), string(rest))
		h.N, h.Prev, h.At, h.Clock = 2, record.HashOf(text), h.At+gapAfter.Microseconds()+1, clockGap
	}
}

func TestOpenBlock_RefusesWhatWasChanged(t *testing.T) {
	keys, signers := testKeys(t), testSigners(t)
	data, err := os.ReadFile("testdata/block-2.jsonl")
	require.NoError(t, err)
	signed, rest, err := firstLine(data)
	require.NoError(t, err)
	lines := bytes.SplitAfter(rest, []byte("\n"))
	head := append(slices.Clone(signed), '\n')
	for name, changed := range map[string][]byte{
		"empty":                 {},
		"no line feed":          signed,
		"no entries":            head,
		"an entry less":         slices.Concat(head, lines[0]),
		"an entry twice":        slices.Concat(head, lines[0], lines[1], lines[1]),
		"entries turned round":  slices.Concat(head, lines[1], lines[0]),
		"last line not whole":   data[:len(data)-1],
		"an empty line":         append(slices.Clone(data), '\n'),
		"another entry":         bytes.Replace(data, []byte(`"one"`), []byte(`"six"`), 1),
		"entry not canonical":   bytes.Replace(data, []byte(`{"id":"one"`), []byte(`{ "id":"one"`), 1),
		"a changed header":      bytes.Replace(data, []byte(`"tnt_one"`), []byte(`"tnt_two"`), 1),
		"header not canonical":  append([]byte(" "), data...),
		"a carriage return":     bytes.Replace(data, []byte("\n"), []byte("\r\n"), 1),
		"signature of one part": bytes.Replace(data, []byte(`"alg":"ml-dsa-87"`), []byte(`"alg":"ml-dsa-65"`), 1),
	} {
		_, err := OpenBlock(2, changed, keys)
		require.Error(t, err, name)
	}
	_, err = OpenBlock(3, data, keys)
	require.Error(t, err, "another name")
	_, err = OpenBlock(2, data, record.KeysOf(signers[0].Public()))
	require.Error(t, err, "one key alone")
	_, err = OpenBlock(2, data, nil)
	require.Error(t, err, "no keys")

	good, err := OpenBlock(2, data, keys)
	require.NoError(t, err)
	for name, change := range map[string]func(*Header){
		"a word for the clock": func(h *Header) { h.Clock = "fine" },
		"epoch 0":              func(h *Header) { h.Epoch = 0 },
		"number 0":             func(h *Header) { h.N = 0 },
		"time below 0":         func(h *Header) { h.At = -1 },
	} {
		h := good.Header
		change(&h)
		b, err := seal(h, good.Entries, signers)
		require.NoError(t, err)
		_, err = OpenBlock(h.N, b, keys)
		require.Error(t, err, name)
	}
	more := record.ObjectValue(append(good.value().Members(), record.Field("more", record.WholeValue(1)))...)
	extra, err := record.Sign(record.PrefixReceipt, more, signers...)
	require.NoError(t, err)
	_, err = OpenBlock(2, slices.Concat(extra, []byte("\n"), rest), keys)
	require.ErrorIs(t, err, errHeader)

	h := good.Header
	h.N = 1
	b, err := seal(h, good.Entries, signers)
	require.NoError(t, err)
	_, err = OpenBlock(1, b, keys)
	require.Error(t, err, "a first block that names another and has no epoch")
}

func TestNewer(t *testing.T) {
	for name, want := range map[string]bool{"vor-receipt/v2": true, "vor-receipt/v10": true, "vor-receipt/v1": false, "vor-receipt/v0": false,
		"vor-receipt/v02": false, "vor-receipt/v+2": false, "vor-receipt/v": false, "vor-receipt/vx": false, "aviary-seal/v2": false, "": false} {
		require.Equal(t, want, newer(name), name)
	}
	_, err := OpenBlock(1, []byte(`{"epoch":1,"schema":"vor-receipt/v2"}`+"\n"), testKeys(t))
	require.ErrorIs(t, err, ErrNewer)
	_, err = OpenBlock(1, []byte(`{"epoch":1,"schema":"aviary-seal/v2"}`+"\n"), testKeys(t))
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrNewer)
}

func TestFollows(t *testing.T) {
	before := Header{N: 4, At: 100, Epoch: 2}
	hash := record.HashOf([]byte("4"))
	good := Block{Header: Header{N: 5, At: 100, Epoch: 2, Prev: hash}}
	require.NoError(t, good.Follows(before, hash))
	for name, change := range map[string]func(*Header){
		"number": func(h *Header) { h.N = 6 }, "prev": func(h *Header) { h.Prev = record.Hash{} },
		"time": func(h *Header) { h.At = 99 }, "epoch": func(h *Header) { h.Epoch = 1 },
	} {
		b := good
		change(&b.Header)
		require.Error(t, b.Follows(before, hash), name)
	}
}

func TestKey(t *testing.T) {
	require.Equal(t, "ledger/000000000042.jsonl", Key(42))
	n, ok := numberOf(Key(42))
	require.True(t, ok)
	require.EqualValues(t, 42, n)
	for _, bad := range []string{"ledger/42.jsonl", "ledger/000000000042.json", "ledger/00000000004x.jsonl", "ledger/000000000000.jsonl",
		"ledger/a/000000000042.jsonl", "ledger/000000000042.jsonl.old"} {
		_, ok := numberOf(bad)
		require.False(t, ok, bad)
	}
}

// The entries stand behind the signatures, where chance never comes. So this target signs what it is given.
func FuzzEntries(f *testing.F) {
	keys, signers := testKeys(f), testSigners(f)
	f.Add([]byte(`{"kind":"idle"}`))
	f.Add([]byte(`{"id":"one","kind":"note"}` + "\n" + `{"kind":"witness","n":[1,{"a":true}]}`))
	f.Fuzz(func(t *testing.T, lines []byte) {
		var entries []Entry
		for line := range bytes.SplitSeq(lines, []byte("\n")) {
			e, err := readEntry(line)
			if err != nil {
				return
			}
			entries = append(entries, e)
		}
		h := Header{At: start.UnixMicro(), Epoch: 1, N: 2, Origin: "https://odin.test", Tenant: "tnt_one"}
		data, err := seal(h, entries, signers)
		if err != nil {
			t.Fatal(err)
		}
		b, err := OpenBlock(2, data, keys)
		if err != nil {
			t.Fatal("entries that are taken alone are refused in a block: ", err)
		}
		if _, rest, _ := firstLine(data); string(rest) != string(lines)+"\n" || len(b.Entries) != len(entries) {
			t.Fatal("the entries are not what was given")
		}
	})
}

func FuzzOpenBlock(f *testing.F) {
	keys := testKeys(f)
	for _, v := range vectors(f) {
		b, err := os.ReadFile("testdata/" + v.File)
		require.NoError(f, err)
		f.Add(v.N, b)
	}
	f.Add(int64(1), []byte("{}\n{}\n"))
	f.Fuzz(func(t *testing.T, n int64, data []byte) {
		b, err := OpenBlock(n, data, keys)
		if err != nil {
			return
		}
		// What is taken is, to the byte, what its parts say.
		var again bytes.Buffer
		again.Write(b.Signed)
		again.WriteByte('\n')
		for _, e := range b.Entries {
			again.Write(e.Line)
			again.WriteByte('\n')
		}
		if !bytes.Equal(again.Bytes(), data) || b.N != n || int64(len(b.Entries)) != b.Count {
			t.Fatal("a block was taken that is not what its parts say")
		}
	})
}
