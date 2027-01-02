package verify_test

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/apitest"
	"github.com/iRavenIO/vor/internal/export"
	"github.com/iRavenIO/vor/internal/verify"
)

const (
	origin = "https://odin.example"
	tenant = "tnt_one"
	// The seeds of the keys of Vör and of the sender in these tests.
	vorSeed, senderSeed = 1, 3
)

var begun = time.Date(2027, 1, 2, 10, 0, 0, 0, time.UTC)

func text(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }

func whole(name string, value int64) record.Member {
	return record.Field(name, record.WholeValue(value))
}

func entry(members ...record.Member) record.Value { return record.ObjectValue(members...) }

func idsOf(signers []record.Signer) (out []string) {
	for _, s := range signers {
		out = append(out, s.Public().ID())
	}
	return out
}

func keysValue(signers []record.Signer) record.Value {
	var keys []record.Value
	for _, s := range signers {
		k := s.Public()
		keys = append(keys, entry(text("alg", k.Algorithm()), text("key_id", k.ID()), text("public_key", base64.StdEncoding.EncodeToString(k.Raw()))))
	}
	return record.ArrayValue(keys...)
}

// page is a block of a book: the signed header and the lines of its entries.
type page struct {
	signed []byte
	hash   record.Hash
	lines  [][]byte
}

// book is a ledger that the test writes itself, signed with keys of its own.
type book struct {
	t     *testing.T
	sign  []record.Signer
	at    time.Time
	pages []page
	// change is applied to the members of every header from now on, before it is signed.
	change func(n int64, m map[string]record.Value)
}

func newBook(t *testing.T, seed byte) *book {
	t.Helper()
	b := &book{t: t, sign: apitest.SignersOf(t, seed), at: begun}
	b.add(entry(text("kind", "epoch"), text("reason", "first"), record.Field("keys", keysValue(b.sign)),
		record.Field("previous", record.ArrayValue()), whole("from", 1)))
	return b
}

// pass moves the clock of the book.
func (b *book) pass(d time.Duration) { b.at = b.at.Add(d) }

// header signs the header of block n over these lines.
func (b *book) header(n int64, prev record.Hash, lines [][]byte) ([]byte, record.Hash) {
	b.t.Helper()
	var joined []byte
	for _, line := range lines {
		hash := record.HashOf(line)
		joined = append(joined, hash[:]...)
	}
	m := map[string]record.Value{"at": record.WholeValue(b.at.UnixMicro()), "count": record.WholeValue(int64(len(lines))),
		"entries": record.TextValue(record.HashOf(joined).String()), "epoch": record.WholeValue(1), "n": record.WholeValue(n),
		"origin": record.TextValue(origin), "prev": record.TextValue(prev.String()), "schema": record.TextValue("vor-receipt/v1"),
		"senders": record.TextValue(record.HashOf([]byte("[]")).String()), "tenant": record.TextValue(tenant)}
	if b.change != nil {
		b.change(n, m)
	}
	names := make([]string, 0, len(m))
	for name := range m {
		names = append(names, name)
	}
	sort.Strings(names)
	var members []record.Member
	for _, name := range names {
		members = append(members, record.Field(name, m[name]))
	}
	body := record.ObjectValue(members...)
	canonical, err := body.Canonical()
	require.NoError(b.t, err)
	signed, err := record.Sign(record.PrefixReceipt, body, b.sign...)
	require.NoError(b.t, err)
	return signed, record.HashOf(canonical)
}

// add writes a block with these entries, a minute after the one before, and gives its number.
func (b *book) add(entries ...record.Value) int64 {
	b.t.Helper()
	b.pass(time.Minute)
	var lines [][]byte
	for _, e := range entries {
		line, err := e.Canonical()
		require.NoError(b.t, err)
		lines = append(lines, line)
	}
	var prev record.Hash
	if len(b.pages) > 0 {
		prev = b.pages[len(b.pages)-1].hash
	}
	n := int64(len(b.pages) + 1)
	signed, hash := b.header(n, prev, lines)
	b.pages = append(b.pages, page{signed: signed, hash: hash, lines: lines})
	return n
}

// files gives the blocks as the objects of the ledger.
func (b *book) files() [][]byte {
	var out [][]byte
	for _, p := range b.pages {
		out = append(out, append(append(bytes.Clone(p.signed), '\n'), joinLines(p.lines)...))
	}
	return out
}

func joinLines(lines [][]byte) []byte {
	var out []byte
	for _, line := range lines {
		out = append(append(out, line...), '\n')
	}
	return out
}

// shown is one line of an evidence file.
type shown struct {
	Header  string   `json:"header"`
	Hashes  []string `json:"entry_hashes"`
	Entries []string `json:"entries"`
}

// evidence is an evidence file in parts, so that a test can change one.
type evidence struct {
	first  map[string]string
	blocks []shown
	head   string
}

// evidence shows every block of the book with all its entries.
func (b *book) evidence(device, stream string) *evidence {
	out := &evidence{first: map[string]string{"schema": "vor-evidence/v1", "origin": origin, "tenant": tenant, "device_id": device,
		"stream": stream, "made_at": "2027-01-02T12:00:00Z"}}
	for _, p := range b.pages {
		s := shown{Header: base64.StdEncoding.EncodeToString(p.signed), Hashes: []string{}, Entries: []string{}}
		for _, line := range p.lines {
			s.Hashes, s.Entries = append(s.Hashes, record.HashOf(line).String()), append(s.Entries, string(line))
		}
		out.blocks = append(out.blocks, s)
	}
	out.head = out.blocks[len(out.blocks)-1].Header
	return out
}

func (e *evidence) bytes(t *testing.T) []byte {
	t.Helper()
	var out bytes.Buffer
	w := json.NewEncoder(&out)
	w.SetEscapeHTML(false)
	require.NoError(t, w.Encode(e.first))
	for _, b := range e.blocks {
		require.NoError(t, w.Encode(b))
	}
	require.NoError(t, w.Encode(map[string]string{"head": e.head}))
	return out.Bytes()
}

// sending is a run of a test sender with everything that Vör would hold of it.
type sending struct {
	d     *apitest.Sender
	run   string
	last  int64
	lines [][]byte
	held  verify.Run
}

// newSending makes a run of some records under a seal, with its end or without.
func newSending(t *testing.T, ended bool) *sending {
	t.Helper()
	d := apitest.NewSender(t, device, senderSeed)
	s := &sending{d: d, run: d.NewRun(t)}
	d.Add(t, s.run, 4)
	s.last = d.Seal(t, s.run)
	if ended {
		s.last = d.End(t, s.run)
	}
	s.read(t)
	return s
}

// read takes the records and seals from the sender again.
func (s *sending) read(t *testing.T) {
	t.Helper()
	lines, seals := s.d.Lines(t, s.run, 1, s.last)
	entries, installSeals := s.d.Entries(t, 1, 0)
	s.lines = lines
	s.held = verify.Run{RunID: s.run, DeviceID: device, Seals: append(seals, installSeals...), Install: entries, Keys: s.d.Keys(),
		Policy: record.PolicyHybrid}
}

// file writes the run file over these lines with the keys of these signers.
func (s *sending) file(t *testing.T, lines [][]byte, signers ...record.Signer) []byte {
	t.Helper()
	if len(signers) == 0 {
		signers = s.d.Signers
	}
	var keys []record.PublicKey
	for _, signer := range signers {
		keys = append(keys, signer.Public())
	}
	var out bytes.Buffer
	_, err := export.RunFile(&out, s.held, keys, lines, begun)
	require.NoError(t, err)
	return out.Bytes()
}

// segment is the entry of the ledger for the records first to last of these lines.
func (s *sending) segment(lines [][]byte, first, last int64) record.Value {
	return entry(text("kind", "segment"), text("device_id", device), text("stream", s.run), whole("first", first), whole("last", last),
		text("head", record.HashOf(lines[last-1]).String()))
}

// changed gives a value that differs from v in the smallest way that keeps its kind.
func changed(v record.Value) record.Value {
	switch v.Kind() {
	case record.Object:
		members := v.Members()
		out := make([]record.Member, len(members))
		copy(out, members)
		out[0] = record.Field(out[0].Name, changed(out[0].Value))
		return record.ObjectValue(out...)
	case record.Array:
		items := v.Items()
		if len(items) == 0 {
			return record.ArrayValue(record.TextValue("x"))
		}
		return record.ArrayValue(items[:len(items)-1]...)
	}
	if n, ok := v.Whole(); ok {
		return record.WholeValue(n + 1)
	}
	s, _ := v.Text()
	if _, ok := record.ParseHash(s); ok {
		last := byte('0')
		if s[len(s)-1] == '0' {
			last = '1'
		}
		return record.TextValue(s[:len(s)-1] + string(last))
	}
	return record.TextValue(s + "x")
}

// without gives the canonical line of an object with one member changed.
func without(t *testing.T, line []byte, name string) []byte {
	t.Helper()
	v, err := record.Parse(line, record.MaxLine)
	require.NoError(t, err)
	var members []record.Member
	for _, m := range v.Members() {
		if m.Name == name {
			m = record.Field(name, changed(m.Value))
		}
		members = append(members, m)
	}
	out, err := record.ObjectValue(members...).Canonical()
	require.NoError(t, err)
	return out
}

func namesOf(t *testing.T, line []byte) (out []string) {
	t.Helper()
	v, err := record.Parse(line, record.MaxLine)
	require.NoError(t, err)
	for _, m := range v.Members() {
		out = append(out, m.Name)
	}
	return out
}
