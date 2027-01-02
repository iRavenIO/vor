package verify

import (
	"crypto/x509"
	"encoding/base64"
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/iRavenIO/aviary/go/record"
)

// FitsTogether is the state of files that agree with each other while nobody gave the ids of the keys: they prove
// nothing about who made them.
const FitsTogether = "fits"

// Connected is the state of two headers that are one block, or that the headers between them join into one chain. A
// header brings no key, so it says nothing about who signed them.
const Connected = "connected"

// Faults of the ledger, beside those of the cover and of go/record.
const (
	// FaultKeys: the run file has other keys than the given ones and those that key statements join to them.
	FaultKeys = "keys"
	// FaultReceipt: a header is not signed by the given keys of Vör, or is of another installation, tenant or epoch.
	FaultReceipt = "receipt"
	// FaultEntries: the entry hashes of a block are not those of its header, or an entry shown is not among them.
	FaultEntries = "entries"
	// FaultChain: two headers do not link, or the time goes back.
	FaultChain = "chain"
)

// Found is a fault with its place: the record, the block, or neither.
type Found struct {
	Kind       string
	Seq, Block int64
	Detail     string
}

func (f Found) String() string {
	out := "fault: " + f.Kind
	if f.Seq > 0 {
		out += fmt.Sprintf(", record %d", f.Seq)
	}
	if f.Block > 0 {
		out += fmt.Sprintf(", block %d", f.Block)
	}
	if f.Detail != "" {
		out += ": " + f.Detail
	}
	return out
}

// Report is the answer of a check.
type Report struct {
	// State is Proven, NotEnded, RecordProven, FitsTogether, Connected, Lost or Fault.
	State string
	// Records is how many records were gone over, and Through the newest sealed record that the entries cover.
	Records, Through int64
	// ClosedByCore: the end of the run was written by the core on the word of the place.
	ClosedByCore bool
	Fault        *Found
	// Said is what the answer says beside the verdict, in order.
	Said []string
}

func (r *Report) say(text string, args ...any) { r.Said = append(r.Said, fmt.Sprintf(text, args...)) }

func (r *Report) fail(kind string, seq, block int64, detail string, args ...any) {
	if r.Fault == nil {
		r.State, r.Fault = Fault, &Found{Kind: kind, Seq: seq, Block: block, Detail: fmt.Sprintf(detail, args...)}
	}
}

// Verdict is the last line of the answer.
func (r Report) Verdict() string {
	switch r.State {
	case Proven:
		if r.ClosedByCore {
			return "proven, the end was written by the core on the word of the place"
		}
		return "proven"
	case NotEnded:
		return fmt.Sprintf("proven up to record %d, not ended", r.Through)
	case RecordProven:
		return "record proven, time of receipt needs the full ledger"
	case FitsTogether:
		return "fits together, keys not compared"
	case Lost:
		return "lost in a restore that the ledger names, signatures not checked"
	case Connected:
		return "one chain, signatures not checked"
	}
	if r.Fault != nil {
		return r.Fault.String()
	}
	return "fault"
}

// Exit is the exit code of the program for the answer: 0 for what is proven and for two headers of one chain, 3 for a
// header that a restore gave up and for records whose time of receipt is not proven, and 1 for what is not proven.
func (r Report) Exit() int {
	if r.State == Proven || r.State == NotEnded || r.State == Connected {
		return 0
	}
	if r.State == Lost || r.State == RecordProven {
		return 3
	}
	return 1
}

// when writes the time of a block.
func when(micros int64) string { return time.UnixMicro(micros).UTC().Format("2006-01-02 15:04:05 UTC") }

// chain is the state of a walk over blocks in their order.
type chain struct {
	r              *Report
	origin, tenant string
	// keys are those that sign the blocks of the epoch, and begun the epochs that came so far.
	keys  record.Keys
	begun []begun
	last  *Header
	// epoch is the one that an entry began last.
	epoch int64
	// whole is set for a copy of the ledger, where no number may be missing.
	whole   bool
	unknown map[string]int
	acts    *acts
	stamps  stamps
	// named tells which tombstones and forks the answer names.
	named func(Entry) bool
}

// wellFormed checks the form of the keys in every epoch entry. A file brings the bytes of a key. What makes a key one of Vör is
// its id, which comes from the caller.
func wellFormed(blocks []Block) error {
	for _, b := range blocks {
		for _, e := range b.Entries {
			if e.Kind != kindEpoch {
				continue
			}
			if _, err := keysOf(e); err != nil {
				return err
			}
		}
	}
	return nil
}

// header checks a header that stands alone: who signed it, and for which installation.
func (c *chain) header(h Header) bool {
	switch {
	case h.Epoch != c.epoch:
		c.r.fail(FaultReceipt, 0, h.N, "the header is of epoch %d, and no entry that is shown begins it", h.Epoch)
	case !h.SignedBy(c.keys):
		c.r.fail(FaultReceipt, 0, h.N, "the header is not signed by the keys of its epoch")
	case h.Origin != c.origin || h.Tenant != c.tenant:
		c.r.fail(FaultReceipt, 0, h.N, "the header was signed for another installation or tenant")
	default:
		return true
	}
	return false
}

// follows checks a header against the one before it. Between the two there are as many objects that a restore passed.
func (c *chain) follows(h Header, between int64) bool {
	before := c.last
	c.last = &h
	switch {
	case before == nil:
		if c.whole && (h.N != 1+between || h.Prev != record.Hash{}) {
			c.r.fail(FaultChain, 0, h.N, "the first block does not begin the chain")
			return false
		}
	case !c.whole && h.N == before.N && h.Hash == before.Hash:
		// The newest header of an evidence file may be that of its last block.
	case h.N <= before.N || (c.whole && h.N != before.N+1+between):
		c.r.fail(FaultChain, 0, h.N, "the block does not come after block %d", before.N)
		return false
	case h.At < before.At:
		c.r.fail(FaultChain, 0, h.N, "the time of the block is before that of block %d", before.N)
		return false
	case h.N == before.N+1+between && h.Prev != before.Hash:
		c.r.fail(FaultChain, 0, h.N, "the block does not name block %d as the one before it", before.N)
		return false
	}
	return true
}

// block checks a block and takes what it says.
func (c *chain) block(b Block) bool { return c.stands(b) && c.says(b) }

// stands checks a block: its header, its entries, its place.
func (c *chain) stands(b Block) bool {
	if b.begins() {
		if b.Epoch <= c.epoch {
			c.r.fail(FaultChain, 0, b.N, "the block begins epoch %d, which had begun", b.Epoch)
			return false
		}
		is, err := begunBy(b)
		if err != nil {
			c.r.fail(FaultEntries, 0, b.N, "the entry that begins the epoch holds a key that is none")
			return false
		}
		if len(c.begun) > 0 && (is.reason == reasonChanged || is.reason == reasonStolen) && !b.SignedBy(c.keys) {
			c.r.fail(FaultReceipt, 0, b.N, "the keys before did not sign the block that brings the new ones")
			return false
		}
		c.epoch, c.keys, c.begun = b.Epoch, is.of(is.ids()), append(slices.Clone(c.begun), is)
	}
	if !c.header(b.Header) {
		return false
	}
	if !b.entriesHold() {
		c.r.fail(FaultEntries, 0, b.N, "the entries are not those that the header names")
		return false
	}
	return c.follows(b.Header, int64(len(b.passed())))
}

// says takes what the entries of a block say.
func (c *chain) says(b Block) bool {
	c.r.sayRestore(b)
	c.r.sayRenewed(b)
	for _, e := range b.Entries {
		if !slices.Contains(known, e.Kind) {
			c.unknown[e.Kind]++
		}
		if c.named(e) {
			c.acts.name(c.r, b, e)
		}
		if found := c.acts.see(b, e); found != nil {
			c.r.State, c.r.Fault = Fault, found
			return false
		}
	}
	return c.stamp(b)
}

// strangers says how many entries this version does not know. They are never a fault.
func (c *chain) strangers() {
	kinds := make([]string, 0, len(c.unknown))
	for kind := range c.unknown {
		kinds = append(kinds, kind)
	}
	sort.Strings(kinds)
	for _, kind := range kinds {
		c.r.say("entries of the kind %q, which this version does not know: %d", kind, c.unknown[kind])
	}
}

// RunFiles are the two files of an export and the ids of the keys, which must come from somewhere else than the files.
type RunFiles struct {
	Run, Evidence       []byte
	SenderKeys, VorKeys []string
	// Who are openings, or nil.
	Who Who
	// Authorities are certificates of time stamp authorities, which must come from somewhere else than the files too.
	Authorities []*x509.Certificate
	// Journal is the account that a run kept of itself, or nil. It is held against the digest in the run.ended of the run Of, or of
	// the only run that the log names. Part is the part of that run, or 0 for its newest.
	Journal []byte
	Of      string
	Part    int64
}

// joined gives the ids of the sender's keys: the given ones, and those that a key statement in the ledger joins to
// them. A statement joins the keys of its entry when keys that are already among them signed it, and the new ones too.
func joined(given []string, device string, blocks []Block) []string {
	pool := map[string]record.PublicKey{}
	out := slices.Clone(given)
	for _, b := range blocks {
		for _, e := range b.Entries {
			if e.Kind != kindSender || e.text("device_id") != device {
				continue
			}
			keys, err := keysOf(e)
			if err != nil || len(keys) == 0 {
				continue
			}
			for _, key := range keys {
				pool[key.ID()] = key
			}
			var old []record.PublicKey
			for _, id := range out {
				if key, ok := pool[id]; ok {
					old = append(old, key)
				}
			}
			statement, err := base64.StdEncoding.DecodeString(e.text("statement"))
			if err != nil {
				continue
			}
			_, byOld := record.Open(record.PrefixKeyChange, statement, record.PolicyHybrid, record.KeysOf(old...))
			_, byNew := record.Open(record.PrefixKeyChange, statement, record.PolicyHybrid, record.KeysOf(keys...))
			if byOld != nil || byNew != nil {
				continue
			}
			for _, key := range keys {
				if !slices.Contains(out, key.ID()) {
					out = append(out, key.ID())
				}
			}
		}
	}
	return out
}

// CheckRun checks the two files of an export against each other and against the given keys. The error is ErrForm for
// a file that cannot be read.
func CheckRun(in RunFiles) (Report, error) {
	var r Report
	if _, err := lines(in.Run); err != nil {
		return r, err
	}
	x, err := record.ReadExport(in.Run)
	if err != nil {
		return r, formless("the run file: %v", err)
	}
	ev, err := ReadEvidence(in.Evidence)
	if err != nil {
		return r, err
	}
	if err := wellFormed(ev.Blocks); err != nil {
		return r, err
	}
	r.say("run %s of device %s", x.RunID, x.DeviceID)
	r.say("evidence of %s, tenant %s, made %s", ev.Origin, ev.Tenant, ev.Made)

	// The ledger first: everything after it rests on what its entries say.
	c := &chain{r: &r, origin: ev.Origin, tenant: ev.Tenant, unknown: map[string]int{}, acts: newActs(in.Who),
		stamps: stamps{authorities: in.Authorities, seen: map[record.Hash]bool{}},
		named:  func(e Entry) bool { return e.text("device_id") == x.DeviceID && e.text("stream") == x.RunID }}
	var stretches []Stretch
	var headers []placed
	ended := int64(0)
	for _, b := range ev.Blocks {
		if !c.block(b) {
			return r, nil
		}
		headers = append(headers, placed{Header: b.Header, between: int64(len(b.passed()))})
		for _, e := range b.Entries {
			if e.text("device_id") != x.DeviceID || e.text("stream") != x.RunID {
				continue
			}
			switch e.Kind {
			case kindSegment:
				head, ok := record.ParseHash(e.text("head"))
				if !ok {
					r.fail(FaultEntries, 0, b.N, "a segment entry names no hash")
					return r, nil
				}
				headers[len(headers)-1].receipt = true
				stretches = append(stretches, Stretch{First: e.whole("first"), Last: e.whole("last"), Head: head, Block: b.N})
			case kindTombstone:
				ended = max(ended, e.whole("last"))
			}
		}
	}
	if !c.header(ev.Head) || !c.follows(ev.Head, 0) {
		return r, nil
	}
	headers = append(headers, placed{Header: ev.Head})
	var late placed
	unproven := false
	if len(in.VorKeys) > 0 {
		proven, ok := c.trusted(in.VorKeys, headers)
		if !ok {
			return r, nil
		}
		late, unproven = open(headers, proven)
	}
	r.say("%d blocks, the newest header is that of block %d of %s", len(ev.Blocks), ev.Head.N, when(ev.Head.At))
	c.strangers()
	c.acts.rests(&r)
	if ended > 0 {
		r.fail(FaultEnded, ended, 0, "the records up to this one ended, and this version cannot check the rest of a run file")
		return r, nil
	}
	if ev.Device != x.DeviceID || ev.Stream != x.RunID {
		r.fail(FaultCover, 0, 0, "the evidence is about another run than the run file")
		return r, nil
	}

	// The run itself, and the entries that must cover it.
	said := Cover(x.Log(record.PolicyHybrid), stretches)
	r.Records, r.Through = said.Records, min(said.SealedThrough, said.Records)
	if said.State == Fault {
		r.fail(said.Kind, said.Seq, said.Block, "")
		return r, nil
	}
	if len(in.SenderKeys) > 0 && !x.KeysAre(joined(in.SenderKeys, x.DeviceID, ev.Blocks)...) {
		r.fail(FaultKeys, 0, 0, "the run file has other keys than the given ones")
		return r, nil
	}
	r.say("%d records, sealed through record %d", r.Records, said.SealedThrough)
	if said.Relayed > 0 {
		r.say("%d of them are the word of another system: nobody can prove what happened to them before the sender learned them", said.Relayed)
	}
	if said.Unknown > 0 {
		r.say("%d members of their events are not known to this program. They are in the hashes, and what they say is not looked at", said.Unknown)
	}
	if in.Journal != nil && !r.journal(in, x.Log(record.PolicyHybrid)) {
		return r, nil
	}
	c.held(headers)
	r.ClosedByCore = said.ClosedByCore
	switch {
	case len(in.SenderKeys) == 0 || len(in.VorKeys) == 0:
		r.State = FitsTogether
		if len(in.SenderKeys) == 0 {
			r.say("no key of the sender was given: the run file was checked with the keys that it brings")
		}
		if len(in.VorKeys) == 0 {
			r.say("no key of Vör was given: the headers were checked with the keys that the evidence brings")
		}
	case unproven:
		r.State = RecordProven
		if said.State == NotEnded {
			r.say("the run is proven up to record %d and has not ended", r.Through)
		}
		r.say("block %d lies in epoch %d, whose keys were stolen or lost since: only a full copy of the ledger shows when its records came", late.N, late.Epoch)
	default:
		r.State = said.State
	}
	return r, nil
}
