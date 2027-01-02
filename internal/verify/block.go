package verify

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/iRavenIO/aviary/go/record"
)

const (
	// receiptSchema names the form of a header that this program reads.
	receiptSchema = "vor-receipt/v1"
	// EvidenceSchema names the form of an evidence file.
	EvidenceSchema = "vor-evidence/v1"
	// MaxLine is the longest line that is parsed.
	MaxLine = record.MaxLine
	// signatures is the member of a signed line that holds who signed it.
	signatures = "signatures"
)

// The kinds of entry that the checks read. An entry of another kind is counted and never a fault.
const (
	kindEpoch     = "epoch"
	kindSegment   = "segment"
	kindSender    = "sender"
	kindFork      = "fork"
	kindTombstone = "tombstone"
	kindPerson    = "person"
	kindRetention = "retention"
	kindWithdrawn = "withdrawn"
	kindHold      = "hold"
	kindRelease   = "release"
	kindChecked   = "checked"
)

// known are the kinds of entry that this version knows.
var known = []string{kindEpoch, "idle", kindPerson, kindSender, kindSegment, "setting", "clock", kindFork, kindTimestamp, "export", kindTombstone,
	kindRetention, kindWithdrawn, kindHold, kindRelease, kindChecked, "access", "review", "writer", "alert", "erasure"}

// ErrForm says that a file is not in the form that it must have. It is no fault of what the file says: the file cannot
// be read.
var ErrForm = errors.New("verify: a file is not in its form")

func formless(what string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrForm, fmt.Sprintf(what, args...))
}

// Entry is one entry of a block.
type Entry struct {
	Kind  string
	Value record.Value
	Line  []byte
	Hash  record.Hash
}

func (e Entry) text(name string) string { t, _ := e.Value.Get(name).Text(); return t }

func (e Entry) whole(name string) int64 { n, _ := e.Value.Get(name).Whole(); return n }

// ReadEntry reads the line of an entry: canonical JSON of an object with a kind.
func ReadEntry(line []byte) (Entry, error) {
	if len(line) > MaxLine {
		return Entry{}, formless("an entry is longer than %d bytes", MaxLine)
	}
	v, err := record.Parse(line, MaxLine)
	if err != nil || v.Kind() != record.Object {
		return Entry{}, formless("an entry is no object")
	}
	text, err := v.Canonical()
	if err != nil || !bytes.Equal(text, line) {
		return Entry{}, formless("an entry is not canonical")
	}
	kind, ok := v.Get("kind").Text()
	if !ok || kind == "" {
		return Entry{}, formless("an entry has no kind")
	}
	return Entry{Kind: kind, Value: v, Line: line, Hash: record.HashOf(line)}, nil
}

// Header is the signed line of a block, as it says itself. Nothing in it is true before its signatures were checked.
type Header struct {
	// At is the time of the block, in microseconds.
	At, Count, Epoch, N    int64
	Entries, Prev, Senders record.Hash
	Origin, Tenant, Clock  string
	// Signed are the bytes of the line, and Hash is that of the header without its signatures: what the next block
	// names as prev.
	Signed []byte
	Hash   record.Hash
}

// ReadHeader reads a signed header. It checks the form, not the signatures.
func ReadHeader(signed []byte) (Header, error) {
	h := Header{Signed: signed}
	if len(signed) > MaxLine {
		return h, formless("a header is longer than %d bytes", MaxLine)
	}
	v, err := record.Parse(signed, MaxLine)
	if err != nil || v.Kind() != record.Object {
		return h, formless("a header is no object")
	}
	if text, err := v.Canonical(); err != nil || !bytes.Equal(text, signed) {
		return h, formless("a header is not canonical")
	}
	if v.Get(signatures).Kind() != record.Array {
		return h, formless("a header has no signatures")
	}
	body := record.ObjectValue(slices.DeleteFunc(slices.Clone(v.Members()), func(m record.Member) bool { return m.Name == signatures })...)
	ok := true
	whole := func(name string) int64 {
		n, is := body.Get(name).Whole()
		ok = ok && is && n >= 0
		return n
	}
	text := func(name string) string {
		s, is := body.Get(name).Text()
		ok = ok && is
		return s
	}
	hash := func(name string) record.Hash {
		sum, is := record.ParseHash(text(name))
		ok = ok && is
		return sum
	}
	h.At, h.Count, h.Epoch, h.N = whole("at"), whole("count"), whole("epoch"), whole("n")
	h.Entries, h.Prev, h.Senders = hash("entries"), hash("prev"), hash("senders")
	h.Origin, h.Tenant = text("origin"), text("tenant")
	members := 10
	if body.Get("clock").Kind() != record.Absent {
		h.Clock, members = text("clock"), 11
	}
	if !ok || text("schema") != receiptSchema || len(body.Members()) != members || h.N < 1 {
		return h, formless("a header has not the members of %s", receiptSchema)
	}
	canonical, err := body.Canonical()
	if err != nil {
		return h, formless("a header is not canonical")
	}
	h.Hash = record.HashOf(canonical)
	return h, nil
}

// SignedBy tells whether the signatures of a header hold under the keys: one of each algorithm.
func (h Header) SignedBy(keys record.Keys) bool {
	_, err := record.Open(record.PrefixReceipt, h.Signed, record.PolicyHybrid, keys)
	return err == nil
}

// Block is a block as far as a file shows it. An evidence file shows every entry hash and only some entries; a copy of
// the ledger shows them all.
type Block struct {
	Header
	Hashes  []record.Hash
	Entries []Entry
}

// entriesHold tells whether the entry hashes are those that the header names, and every entry shown is among them.
func (b Block) entriesHold() bool {
	joined := make([]byte, 0, len(b.Hashes)*len(record.Hash{}))
	for _, hash := range b.Hashes {
		joined = append(joined, hash[:]...)
	}
	if int64(len(b.Hashes)) != b.Count || record.HashOf(joined) != b.Header.Entries {
		return false
	}
	for _, e := range b.Entries {
		if !slices.Contains(b.Hashes, e.Hash) {
			return false
		}
	}
	return true
}

// ReadBlock reads the object of a block: the header line, then its entries.
func ReadBlock(data []byte) (Block, error) {
	line, rest, ok := bytes.Cut(data, []byte{'\n'})
	if !ok {
		return Block{}, formless("a block has no whole header line")
	}
	h, err := ReadHeader(line)
	if err != nil {
		return Block{}, err
	}
	b := Block{Header: h}
	for len(rest) > 0 {
		if line, rest, ok = bytes.Cut(rest, []byte{'\n'}); !ok {
			return b, formless("the last line of block %d is not whole", h.N)
		}
		e, err := ReadEntry(line)
		if err != nil {
			return b, err
		}
		b.Entries, b.Hashes = append(b.Entries, e), append(b.Hashes, e.Hash)
	}
	return b, nil
}

// keysOf reads the public keys that an entry holds in full. A key whose id is not the hash of its bytes is refused.
func keysOf(e Entry) ([]record.PublicKey, error) {
	var out []record.PublicKey
	for _, item := range e.Value.Get("keys").Items() {
		alg, _ := item.Get("alg").Text()
		id, _ := item.Get("key_id").Text()
		encoded, _ := item.Get("public_key").Text()
		raw, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return nil, formless("a key of an entry %s is not base64", e.Kind)
		}
		key, err := record.NewPublicKey(alg, raw)
		if err != nil || key.ID() != id {
			return nil, formless("a key of an entry %s is not the key of its id", e.Kind)
		}
		out = append(out, key)
	}
	return out, nil
}

// Evidence is an evidence file: what the ledger says of a run, in the blocks as they were signed.
type Evidence struct {
	Origin, Tenant, Device, Stream, Made string
	Blocks                               []Block
	Head                                 Header
}

// lines cuts a file into its lines. An empty last line is none.
func lines(data []byte) ([][]byte, error) {
	var out [][]byte
	for len(data) > 0 {
		line, rest, _ := bytes.Cut(data, []byte{'\n'})
		if len(line) > MaxLine {
			return nil, formless("line %d is longer than %d bytes", len(out)+1, MaxLine)
		}
		out, data = append(out, line), rest
	}
	return out, nil
}

// strict reads a line of JSON into a value and takes no member that the value has not.
func strict(line []byte, into any) bool {
	d := json.NewDecoder(bytes.NewReader(line))
	d.DisallowUnknownFields()
	return d.Decode(into) == nil && !d.More()
}

// ReadEvidence reads an evidence file. It checks the form, and nothing of what the file says.
func ReadEvidence(data []byte) (*Evidence, error) {
	all, err := lines(data)
	if err != nil {
		return nil, err
	}
	if len(all) < 2 {
		return nil, formless("an evidence file has a first and a last line")
	}
	var first struct {
		Schema string `json:"schema"`
		Origin string `json:"origin"`
		Tenant string `json:"tenant"`
		Device string `json:"device_id"`
		Stream string `json:"stream"`
		Made   string `json:"made_at"`
	}
	if !strict(all[0], &first) || first.Schema != EvidenceSchema {
		return nil, formless("the first line is not that of %s", EvidenceSchema)
	}
	out := &Evidence{Origin: first.Origin, Tenant: first.Tenant, Device: first.Device, Stream: first.Stream, Made: first.Made}
	for i, line := range all[1 : len(all)-1] {
		var shown struct {
			Header  string   `json:"header"`
			Hashes  []string `json:"entry_hashes"`
			Entries []string `json:"entries"`
		}
		if !strict(line, &shown) {
			return nil, formless("line %d is not that of a block", i+2)
		}
		signed, err := base64.StdEncoding.DecodeString(shown.Header)
		if err != nil {
			return nil, formless("the header of line %d is not base64", i+2)
		}
		h, err := ReadHeader(signed)
		if err != nil {
			return nil, err
		}
		b := Block{Header: h}
		for _, text := range shown.Hashes {
			hash, ok := record.ParseHash(text)
			if !ok {
				return nil, formless("an entry hash of line %d is no hash", i+2)
			}
			b.Hashes = append(b.Hashes, hash)
		}
		for _, text := range shown.Entries {
			e, err := ReadEntry([]byte(text))
			if err != nil {
				return nil, err
			}
			b.Entries = append(b.Entries, e)
		}
		out.Blocks = append(out.Blocks, b)
	}
	var last struct {
		Head string `json:"head"`
	}
	if !strict(all[len(all)-1], &last) {
		return nil, formless("the last line is not the newest header")
	}
	signed, err := base64.StdEncoding.DecodeString(last.Head)
	if err != nil {
		return nil, formless("the newest header is not base64")
	}
	if out.Head, err = ReadHeader(signed); err != nil {
		return nil, err
	}
	return out, nil
}
