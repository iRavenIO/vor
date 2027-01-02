package verify

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
)

// CheckLedger checks a copy of the ledger: every block, and the chain from the first. blocks gives the objects of the
// blocks in the order of their numbers. The ids of Vör's keys must come from somewhere else than the copy.
func CheckLedger(blocks [][]byte, ids []string, who Who) (Report, error) {
	var r Report
	if len(blocks) == 0 {
		return r, formless("there is no block")
	}
	read := make([]Block, len(blocks))
	for i, data := range blocks {
		var err error
		if read[i], err = ReadBlock(data); err != nil {
			return r, err
		}
	}
	keys, err := vorKeys(read, ids)
	if err != nil {
		return r, err
	}
	all := newActs(who)
	all.whole = true
	c := &chain{r: &r, origin: read[0].Origin, tenant: read[0].Tenant, keys: keys, whole: true, unknown: map[string]int{}, acts: all,
		named: func(Entry) bool { return true }}
	entries := 0
	for _, b := range read {
		if !c.block(b) {
			return r, nil
		}
		if b.N == 1 && (len(b.Entries) == 0 || b.Entries[0].Kind != kindEpoch) {
			r.fail(FaultChain, 0, 1, "the first block does not begin with an epoch")
			return r, nil
		}
		entries += len(b.Entries)
	}
	r.say("ledger of %s, tenant %s", c.origin, c.tenant)
	r.say("%d blocks with %d entries, the newest is block %d of %s", len(read), entries, c.last.N, when(c.last.At))
	c.strangers()
	c.acts.rests(&r)
	r.Records = int64(len(read))
	if len(ids) == 0 {
		r.State = FitsTogether
		r.say("no key of Vör was given: the headers were checked with the keys that the copy brings")
		return r, nil
	}
	r.State = Proven
	return r, nil
}

// FaultSplit: two headers of one epoch and one number have two hashes. Each alone may be valid: together they show that
// the ledger was given out in two forms.
const FaultSplit = "split"

// headerOf reads a signed header from a file: the line itself, its base64, or the JSON of a block as the read routes
// give it, whose member header holds the base64.
func headerOf(data []byte) (Header, error) {
	data = bytes.TrimSpace(data)
	var shown struct {
		Header string `json:"header"`
		Head   string `json:"head"`
	}
	if json.Unmarshal(data, &shown) == nil && shown.Header+shown.Head != "" {
		data = []byte(shown.Header + shown.Head)
	}
	if signed, err := base64.StdEncoding.DecodeString(string(data)); err == nil {
		data = signed
	}
	return ReadHeader(data)
}

// headersOf reads the headers between two: a list of blocks as the read routes give them, or one header to a line.
func headersOf(data []byte) ([]Header, error) {
	var page struct {
		Blocks []struct {
			Header string `json:"header"`
		} `json:"blocks"`
	}
	var out []Header
	if json.Unmarshal(bytes.TrimSpace(data), &page) == nil && len(page.Blocks) > 0 {
		for _, b := range page.Blocks {
			h, err := headerOf([]byte(b.Header))
			if err != nil {
				return nil, err
			}
			out = append(out, h)
		}
		return out, nil
	}
	all, err := lines(data)
	if err != nil {
		return nil, err
	}
	for _, line := range all {
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		h, err := headerOf(line)
		if err != nil {
			return nil, err
		}
		out = append(out, h)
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
	first, err := headerOf(a)
	if err != nil {
		return r, err
	}
	second, err := headerOf(b)
	if err != nil {
		return r, err
	}
	if first.N > second.N {
		first, second = second, first
	}
	r.say("block %d of %s, epoch %d, %s", first.N, when(first.At), first.Epoch, first.Hash)
	r.say("block %d of %s, epoch %d, %s", second.N, when(second.At), second.Epoch, second.Hash)
	r.say("the signatures were not checked: a header brings no key. Check a copy of the ledger with its keys to know who signed")
	if first.Origin != second.Origin || first.Tenant != second.Tenant {
		r.fail(FaultReceipt, 0, second.N, "the two headers are of two installations or tenants")
		return r, nil
	}
	split := func(x, y Header) {
		r.fail(FaultSplit, 0, x.N, "two headers of epoch %d and block %d have two hashes", x.Epoch, x.N)
		r.say("%s", base64.StdEncoding.EncodeToString(x.Signed))
		r.say("%s", base64.StdEncoding.EncodeToString(y.Signed))
	}
	if first.N == second.N {
		if first.Epoch == second.Epoch && first.Hash != second.Hash {
			split(first, second)
			return r, nil
		}
		r.State = Connected
		r.say("the two headers are the same block")
		return r, nil
	}
	var given []Header
	if len(between) > 0 {
		if given, err = headersOf(between); err != nil {
			return r, err
		}
	}
	// The chain from the first to the second: each header must name the one before it.
	at := first
	for n := first.N + 1; n <= second.N; n++ {
		var next *Header
		if n == second.N {
			next = &second
		}
		for i := range given {
			if given[i].N != n {
				continue
			}
			// A header between that is the same block as an end, with another hash, is a split too.
			if next != nil && given[i].Epoch == next.Epoch && given[i].Hash != next.Hash {
				split(given[i], *next)
				return r, nil
			}
			if next == nil {
				next = &given[i]
			}
		}
		if next == nil {
			r.fail(FaultChain, 0, n, "the header of block %d is missing: give the headers between with --headers", n)
			return r, nil
		}
		if next.Prev != at.Hash || next.At < at.At || next.Origin != at.Origin || next.Tenant != at.Tenant {
			r.fail(FaultChain, 0, n, "block %d does not follow block %d", n, at.N)
			return r, nil
		}
		at = *next
	}
	r.State = Connected
	r.say("the chain connects block %d to block %d", first.N, second.N)
	return r, nil
}
