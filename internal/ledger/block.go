// Package ledger is Vör's own chain: numbered, signed blocks in the object store, each written once and naming the one
// before it. Everything that Vör accepts is an entry of a block.
//
// The form of a block. The header is closed: its members under vor-receipt/v1 are at, count, entries, epoch, n, origin,
// prev, schema, senders and tenant, and clock only with "held" or "gap". A header with another member is refused, and
// another form of it needs another schema. The entries are open: a reader takes a kind that it does not know, and a member
// that it does not know in a kind that it knows. It hashes and counts them, and they are never a fault.
// What this version writes has the form of the table kinds, which has no place for a text that a person typed.
//
// The hash of a block is the value that the member prev of the next block holds: record.HashOf over the canonical header
// without its signatures, which is SHA-384 over one zero byte and those bytes.
//
// A new kind may add evidence and never take any away. What changes whether an older block, key or record counts stays
// with the kinds epoch and tombstone, or needs a new schema of the header. A form is read by one release and written from
// the next one: a kind that changes what a writer may do is obeyed by release N and written from N+1.
package ledger

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/iRavenIO/aviary/go/record"
)

const (
	folder = Folder
	suffix = ".jsonl"
	// schema names the form of the header that this file writes and reads.
	schema = family + "1"
	family = "vor-receipt/v"
	// Form is the number of that form in forms.txt. The schema ends with it.
	Form = 1

	// lastNumber is the highest that the twelve digits of a name hold.
	lastNumber = 999_999_999_999

	// The words of a header's clock.
	clockHeld = "held"
	clockGap  = "gap"

	// The kinds of entry that only the ledger itself writes.
	kindEpoch = "epoch"
	kindIdle  = "idle"

	// KindPerson is the entry that ties a reference to the hash of who it is.
	KindPerson = "person"
	// KindSender is the entry of an act on a sender.
	KindSender = "sender"
	// KindSegment is the entry of a stretch of a stream that is held.
	KindSegment = "segment"
	// KindFork is the entry of a second history that a sender showed for a place that is held.
	KindFork = "fork"
	// KindClock is the entry of what the clock of a copy was worth.
	KindClock = "clock"
	// KindTimestamp is the entry of a time stamp token that an authority outside gave over a block.
	KindTimestamp = "timestamp"
	// KindExport is the entry of a run, or of the whole ledger, that somebody took out of Vör.
	KindExport = "export"
	// KindChecked is the entry of a check of the whole store.
	KindChecked = "checked"
	// KindWriter is the entry of a version that began to write, and KindAlert that of an alert that rose or ended.
	KindWriter = "writer"
	KindAlert  = "alert"
	// KindReview is the entry of somebody who reviewed what was logged.
	KindReview = "review"
	// KindAccess is an entry that says that somebody read.
	KindAccess = "access"
	// KindSetting is the entry of a change of a setting of the list Settings.
	KindSetting = "setting"
	// KindTombstone is the entry that ends records of a stream: their data keys are destroyed.
	KindTombstone = "tombstone"
	// KindErasure is the entry of somebody who asked that a person is erased.
	KindErasure = "erasure"
	// KindRetention is the entry of a change of a retention class, and KindWithdrawn the one that takes it back before it
	// counts.
	KindRetention = "retention"
	KindWithdrawn = "withdrawn"
	// KindHold is the entry of a hold, and KindRelease the one that ends it.
	KindHold    = "hold"
	KindRelease = "release"
)

// Folder is where the blocks lie in the sealed area.
const Folder = "ledger/"

// Key is the name of a block's object.
func Key(n int64) string { return fmt.Sprintf("%s%012d%s", folder, n, suffix) }

// numberOf reads the name of a block's object.
func numberOf(key string) (int64, bool) {
	digits, ok := strings.CutSuffix(strings.TrimPrefix(key, folder), suffix)
	if !ok || len(digits) != 12 {
		return 0, false
	}
	var n int64
	for _, d := range []byte(digits) {
		if d < '0' || d > '9' {
			return 0, false
		}
		n = n*10 + int64(d-'0')
	}
	return n, n > 0
}

// Entry is one line of a block below its header.
type Entry struct {
	Kind  string
	Value record.Value
	// Line is the canonical JSON, without the line feed.
	Line []byte
	Hash record.Hash
}

// Known is true when the entry has the form that this version knows for its kind.
func (e Entry) Known() bool {
	form, ok := kinds[e.Kind]
	return ok && form.fits(e.Value)
}

// NewEntry makes the entry of a value.
func NewEntry(value record.Value) (Entry, error) {
	line, err := value.Canonical()
	if err != nil {
		return Entry{}, err
	}
	// What a reader would refuse is refused before it is written.
	return readEntry(line)
}

func readEntry(line []byte) (Entry, error) {
	value, err := record.Parse(line, record.MaxLine)
	if err != nil {
		return Entry{}, err
	}
	if text, err := value.Canonical(); err != nil || !bytes.Equal(text, line) {
		return Entry{}, errors.New("ledger: an entry is not canonical JSON")
	}
	kind, ok := value.Get("kind").Text()
	if !ok || kind == "" {
		return Entry{}, errors.New("ledger: an entry has no kind")
	}
	return Entry{Kind: kind, Value: value, Line: line, Hash: record.HashOf(line)}, nil
}

// digestOf is the member "entries" of a header.
func digestOf(entries []Entry) record.Hash {
	joined := make([]byte, 0, len(entries)*len(record.Hash{}))
	for _, e := range entries {
		joined = append(joined, e.Hash[:]...)
	}
	return record.HashOf(joined)
}

// Header is the signed line of a block.
type Header struct {
	// At is the time of the block, in microseconds.
	At      int64
	Clock   string
	Count   int64
	Entries record.Hash
	Epoch   int64
	N       int64
	Origin  string
	Prev    record.Hash
	Senders record.Hash
	Tenant  string
}

func (h Header) value() record.Value {
	members := []record.Member{
		record.Field("at", record.WholeValue(h.At)),
		record.Field("count", record.WholeValue(h.Count)),
		record.Field("entries", record.TextValue(h.Entries.String())),
		record.Field("epoch", record.WholeValue(h.Epoch)),
		record.Field("n", record.WholeValue(h.N)),
		record.Field("origin", record.TextValue(h.Origin)),
		record.Field("prev", record.TextValue(h.Prev.String())),
		record.Field("schema", record.TextValue(schema)),
		record.Field("senders", record.TextValue(h.Senders.String())),
		record.Field("tenant", record.TextValue(h.Tenant)),
	}
	if h.Clock != "" {
		members = append(members, record.Field("clock", record.TextValue(h.Clock)))
	}
	return record.ObjectValue(members...)
}

// Time is the time of the block.
func (h Header) Time() time.Time { return time.UnixMicro(h.At).UTC() }

var errHeader = errors.New("ledger: a header is not in the form of a block")

// readHeader takes exactly the members of a header.
func readHeader(v record.Value) (Header, error) {
	var h Header
	ok := true
	whole := func(name string) int64 {
		n, is := v.Get(name).Whole()
		ok = ok && is && n >= 0
		return n
	}
	text := func(name string) string {
		s, is := v.Get(name).Text()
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
	ok = ok && text("schema") == schema
	members := 10
	if slices.ContainsFunc(v.Members(), func(m record.Member) bool { return m.Name == "clock" }) {
		h.Clock = text("clock")
		ok = ok && (h.Clock == clockHeld || h.Clock == clockGap)
		members++
	}
	if !ok || len(v.Members()) != members || h.Epoch < 1 || h.N < 1 || h.N > lastNumber {
		return Header{}, errHeader
	}
	return h, nil
}

// Block is a block that was read and checked.
type Block struct {
	Header
	// Hash is the value that the member prev of the next block holds.
	Hash record.Hash
	// Signed is the header with its signatures, as it is stored and as a receipt gives it.
	Signed  []byte
	Entries []Entry
}

// Unknown is how many entries this version does not know.
func (b *Block) Unknown() int {
	n := 0
	for _, e := range b.Entries {
		if !e.Known() {
			n++
		}
	}
	return n
}

// seal makes the bytes of a block.
func seal(h Header, entries []Entry, signers []record.Signer) ([]byte, error) {
	h.Count, h.Entries = int64(len(entries)), digestOf(entries)
	signed, err := record.Sign(record.PrefixReceipt, h.value(), signers...)
	if err != nil {
		return nil, err
	}
	var b bytes.Buffer
	b.Write(signed)
	b.WriteByte('\n')
	for _, e := range entries {
		b.Write(e.Line)
		b.WriteByte('\n')
	}
	return b.Bytes(), nil
}

// openHeader checks the signatures of a header under the keys.
func openHeader(signed []byte, keys record.Keys) (Header, record.Hash, error) {
	body, err := record.Open(record.PrefixReceipt, signed, record.PolicyHybrid, keys)
	if err != nil {
		return Header{}, record.Hash{}, err
	}
	h, err := readHeader(body)
	if err != nil {
		return Header{}, record.Hash{}, err
	}
	text, err := body.Canonical()
	if err != nil {
		return Header{}, record.Hash{}, err
	}
	return h, record.HashOf(text), nil
}

// ErrNewer says that a header names a later form than this program knows. Nobody has checked that claim: without the form
// the signatures cannot be checked.
var ErrNewer = errors.New("ledger: a block says that it was made by a newer version")

// newer is true for the name of a later form.
func newer(name string) bool {
	digits, ok := strings.CutPrefix(name, family)
	n, err := strconv.ParseUint(digits, 10, 32)
	return ok && err == nil && n > 1 && strconv.FormatUint(n, 10) == digits
}

// epochOf reads which epoch a header claims, to find the keys that must have signed it.
func epochOf(signed []byte) (int64, error) {
	v, err := record.Parse(signed, record.MaxLine)
	if err != nil {
		return 0, err
	}
	if name, _ := v.Get("schema").Text(); newer(name) {
		return 0, ErrNewer
	}
	epoch, ok := v.Get("epoch").Whole()
	if !ok {
		return 0, errHeader
	}
	return epoch, nil
}

// firstLine gives the header line of a block's bytes.
func firstLine(data []byte) ([]byte, []byte, error) {
	line, rest, ok := bytes.Cut(data, []byte{'\n'})
	if !ok {
		return nil, nil, errors.New("ledger: a block has no whole header line")
	}
	return line, rest, nil
}

// OpenBlock checks the bytes of the object of block n: its signatures under the keys of its epoch, its number, its count
// and its entries. Its place in the chain is checked by Follows.
func OpenBlock(n int64, data []byte, keys record.Keys) (*Block, error) {
	signed, rest, err := firstLine(data)
	if err != nil {
		return nil, err
	}
	if _, err := epochOf(signed); err != nil {
		return nil, err
	}
	h, hash, err := openHeader(signed, keys)
	if err != nil {
		return nil, err
	}
	if h.N != n {
		return nil, errors.New("ledger: the number of a block is not its name")
	}
	b := &Block{Header: h, Hash: hash, Signed: signed}
	for len(rest) > 0 {
		var line []byte
		var ok bool
		if line, rest, ok = bytes.Cut(rest, []byte{'\n'}); !ok {
			return nil, errors.New("ledger: the last line of a block is not whole")
		}
		e, err := readEntry(line)
		if err != nil {
			return nil, err
		}
		b.Entries = append(b.Entries, e)
	}
	if int64(len(b.Entries)) != h.Count || digestOf(b.Entries) != h.Entries {
		return nil, errors.New("ledger: the entries of a block are not those of its header")
	}
	if n == 1 && (h.Prev != record.Hash{} || len(b.Entries) == 0 || b.Entries[0].Kind != kindEpoch) {
		return nil, errors.New("ledger: the first block does not begin the chain")
	}
	return b, nil
}

// reasonRestored is the reason of an epoch that began with an accepted restore.
const reasonRestored = "restored"

// Skip is an object in the ledger that is no block, and that an accepted restore passed.
type Skip struct {
	N      int64
	Digest string
}

// begins gives the entry that begins the epoch of this block.
func (b *Block) begins() (record.Value, bool) {
	if len(b.Entries) == 0 || b.Entries[0].Kind != kindEpoch {
		return record.Value{}, false
	}
	from, _ := b.Entries[0].Value.Get("from").Whole()
	return b.Entries[0].Value, from == b.N
}

// Skipped gives the objects right before this block that the restore which it begins with passed.
func (b *Block) Skipped() []Skip {
	entry, ok := b.begins()
	if reason, _ := entry.Get("reason").Text(); !ok || reason != reasonRestored {
		return nil
	}
	var out []Skip
	for _, one := range entry.Get("skipped").Items() {
		n, _ := one.Get("n").Whole()
		digest, _ := one.Get("digest").Text()
		out = append(out, Skip{n, digest})
	}
	return out
}

// Follows tells what is wrong when the block is not the next one after a header with that hash. Between the two there can
// be objects that the block says were passed. That they are those objects is for the reader of the store to check.
func (b *Block) Follows(before Header, hash record.Hash) error {
	next := before.N + 1
	for _, s := range b.Skipped() {
		if s.N != next {
			return errors.New("ledger: a block names other numbers as passed than those before it")
		}
		next++
	}
	_, begins := b.begins()
	switch {
	case b.N != next:
		return errors.New("ledger: a number is missing")
	case b.Epoch > before.Epoch && !begins:
		return errors.New("ledger: no entry begins the epoch of a block")
	case b.Epoch == before.Epoch && begins:
		return errors.New("ledger: an entry begins an epoch that had begun")
	case b.Prev != hash:
		return errors.New("ledger: a block does not name the one before it")
	case b.At < before.At:
		return errors.New("ledger: the time of a block is before that of the one before it")
	case b.Epoch < before.Epoch:
		return errors.New("ledger: the epoch of a block is before that of the one before it")
	}
	return nil
}

// firstEntry begins the ledger with the public keys that sign it.
func firstEntry(signers []record.Signer) (Entry, error) {
	return NewEntry(record.ObjectValue(record.Field("kind", record.TextValue(kindEpoch)), record.Field("reason", record.TextValue("first")),
		record.Field("keys", publicKeysOf(signers)), record.Field("previous", record.ArrayValue()), record.Field("from", record.WholeValue(1))))
}

// publicKeysOf gives the public keys of a pair in full.
func publicKeysOf(signers []record.Signer) record.Value {
	var keys []record.Value
	for _, s := range signers {
		k := s.Public()
		keys = append(keys, record.ObjectValue(record.Field("alg", record.TextValue(k.Algorithm())),
			record.Field("key_id", record.TextValue(k.ID())), record.Field("public_key", record.TextValue(base64.StdEncoding.EncodeToString(k.Raw())))))
	}
	return record.ArrayValue(keys...)
}

func idleEntry() (Entry, error) {
	return NewEntry(record.ObjectValue(record.Field("kind", record.TextValue(kindIdle))))
}

// Receipt shows a caller that its entries are in a block that was read back.
type Receipt struct {
	Block int64 `json:"-"`
	// Header is the signed header.
	Header []byte `json:"header"`
	// EntryHashes are those of all entries of the block, in order.
	EntryHashes []string `json:"entry_hashes"`
	// Entries are the caller's own lines.
	Entries []string `json:"entries"`
}

func (b *Block) receipt(hashes []string, own []Entry) *Receipt {
	r := &Receipt{Block: b.N, Header: b.Signed, EntryHashes: hashes}
	for _, e := range own {
		r.Entries = append(r.Entries, string(e.Line))
	}
	return r
}

// ReceiptOf gives the receipt of a block that is in the ledger, for the entries of it that own names.
func (b *Block) ReceiptOf(own func(e Entry) bool) *Receipt {
	var mine []Entry
	for _, e := range b.Entries {
		if own(e) {
			mine = append(mine, e)
		}
	}
	return b.receipt(b.hashes(), mine)
}

func (b *Block) hashes() []string {
	out := make([]string, 0, len(b.Entries))
	for _, e := range b.Entries {
		out = append(out, e.Hash.String())
	}
	return out
}
