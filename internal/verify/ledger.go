package verify

import (
	"bytes"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"slices"

	"github.com/iRavenIO/aviary/go/record"
)

// CheckLedger checks a copy of the ledger: every block, and the chain from the first. blocks gives the objects of the
// blocks in the order of their numbers. The ids of Vör's keys and the certificates
// of time stamp authorities must come from somewhere else than the copy.
func CheckLedger(blocks [][]byte, ids []string, who Who, authorities ...*x509.Certificate) (Report, error) {
	var r Report
	if len(blocks) == 0 {
		return r, formless("there is no block")
	}
	read, bad := make([]Block, len(blocks)), make([]error, len(blocks))
	some := false
	for i, data := range blocks {
		if read[i], bad[i] = ReadBlock(data); bad[i] != nil {
			read[i] = Block{}
		}
		some = some || bad[i] == nil
	}
	if !some {
		return r, bad[0]
	}
	if err := wellFormed(read); err != nil {
		return r, err
	}
	all := newActs(who)
	all.whole = true
	c := &chain{r: &r, origin: read[0].Origin, tenant: read[0].Tenant, whole: true, unknown: map[string]int{}, acts: all,
		stamps: stamps{authorities: authorities, seen: map[record.Hash]bool{}},
		named:  func(Entry) bool { return true }}
	entries, count := 0, 0
	var headers []placed
	for i := 0; i < len(read); i++ {
		before := *c
		if bad[i] != nil {
			n := int64(1)
			if c.last != nil {
				n = c.last.N + 1
			}
			r.fail(FaultChain, 0, n, "the object is no block, and no later block says that a restore passed it: %v", bad[i])
		} else if c.stands(read[i]) && len(read[i].passed()) > 0 {
			r.fail(FaultChain, 0, read[i].N, "the block names objects that a restore passed, and the copy does not hold them")
		}
		if r.Fault != nil {
			// An object that is no block, or not the next one, is passed on the word of a restore alone.
			*c = before
			at, ok := c.past(blocks, read, i)
			if !ok {
				return r, nil
			}
			r.State, r.Fault, i = "", nil, at
			c.stands(read[i])
		}
		b := read[i]
		headers = append(headers, placed{Header: b.Header})
		count++
		if !c.says(b) {
			return r, nil
		}
		if b.N == 1 && (len(b.Entries) == 0 || b.Entries[0].Kind != kindEpoch) {
			r.fail(FaultChain, 0, 1, "the first block does not begin with an epoch")
			return r, nil
		}
		entries += len(b.Entries)
	}
	r.say("ledger of %s, tenant %s", c.origin, c.tenant)
	r.say("%d blocks with %d entries, the newest is block %d of %s", count, entries, c.last.N, when(c.last.At))
	c.strangers()
	c.stampsHeld()
	c.acts.rests(&r)
	r.Records = int64(count)
	if len(ids) == 0 {
		r.State = FitsTogether
		r.say("no key of Vör was given: the headers were checked with the keys that the copy brings")
		return r, nil
	}
	// The chain joins every block to the newest one, so the keys of the newest epoch prove them all.
	if _, ok := c.trusted(ids, headers); !ok {
		return r, nil
	}
	r.State = Proven
	return r, nil
}

// FaultSplit: two headers of one epoch and one number have two hashes. Each alone may be valid: together they show that
// the ledger was given out in two forms.
const FaultSplit = "split"

// shownBlocks reads the headers between two: a list of blocks as the read routes give them, or one header to a line.
func shownBlocks(data []byte) ([]Block, error) {
	var page struct {
		Blocks []json.RawMessage `json:"blocks"`
	}
	var all [][]byte
	if json.Unmarshal(bytes.TrimSpace(data), &page) == nil && len(page.Blocks) > 0 {
		for _, b := range page.Blocks {
			all = append(all, b)
		}
	} else {
		var err error
		if all, err = lines(data); err != nil {
			return nil, err
		}
	}
	var out []Block
	for _, line := range all {
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		b, err := shownBlock(line)
		if err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, nil
}

// CheckHeads compares two signed headers of one ledger. between are the headers between them, when they have different
// numbers. A header brings no key, so its signatures are not checked here: the answer says so, and a split is proof
// only to somebody who checks both signatures with the keys of Vör.
func CheckHeads(a, b, between []byte) (Report, error) {
	var r Report
	// A line that is too long is refused before anything is parsed.
	for _, file := range [][]byte{a, b, between} {
		if _, err := lines(file); err != nil {
			return r, err
		}
	}
	one, err := shownBlock(a)
	if err != nil {
		return r, err
	}
	two, err := shownBlock(b)
	if err != nil {
		return r, err
	}
	first, second := one.Header, two.Header
	if first.N > second.N || (first.N == second.N && first.Epoch > second.Epoch) {
		first, second = second, first
	}
	r.say("block %d of %s, epoch %d, %s", first.N, when(first.At), first.Epoch, first.Hash)
	r.say("block %d of %s, epoch %d, %s", second.N, when(second.At), second.Epoch, second.Hash)
	r.say("the signatures were not checked: a header brings no key. Check a copy of the ledger with its keys to know who signed")
	if first.Origin != second.Origin || first.Tenant != second.Tenant {
		r.fail(FaultReceipt, 0, 0, "the two headers are of two installations or tenants")
		return r, nil
	}
	if first.Hash == second.Hash {
		r.State = Connected
		r.say("the two headers are the same block")
		return r, nil
	}
	given, err := shownBlocks(between)
	if err != nil {
		return r, err
	}
	// Numbers are used again after a restore, so a block is named by its epoch and its number together. One that is
	// the same block as an end, with another hash, is a split.
	for _, x := range append([]Block{{Header: first}}, given...) {
		for _, end := range []Header{first, second} {
			if x.N == end.N && x.Epoch == end.Epoch && x.Hash != end.Hash {
				r.fail(FaultSplit, 0, x.N, "two headers of epoch %d and block %d have two hashes", x.Epoch, x.N)
				r.say("%s", base64.StdEncoding.EncodeToString(x.Signed))
				r.say("%s", base64.StdEncoding.EncodeToString(end.Signed))
				return r, nil
			}
		}
	}
	given = append(given, one, two)
	at, joined := joins(first, second, given)
	if joined {
		r.State = Connected
		r.say("the chain connects block %d to block %d", first.N, second.N)
		return r, nil
	}
	if first.Epoch != second.Epoch {
		old, newer := first, second
		if old.Epoch > newer.Epoch {
			old, newer = newer, old
		}
		if by, ok := gaveUp(old, newer, given); ok {
			r.State = Lost
			r.sayRestore(by)
			r.say("block %d of epoch %d was lost in the restore that block %d accepted", old.N, old.Epoch, by.N)
			return r, nil
		}
		r.say("the headers are of two epochs: when a restore lies between them, give the block that began the later epoch, with its entries, " +
			"and the headers after it with --headers")
	}
	if slices.ContainsFunc(given, func(b Block) bool { return b.N == at.N+1 }) {
		r.fail(FaultChain, 0, at.N+1, "block %d does not follow block %d", at.N+1, at.N)
	} else {
		r.fail(FaultChain, 0, at.N+1, "the header of block %d is missing: give the headers between with --headers", at.N+1)
	}
	return r, nil
}
