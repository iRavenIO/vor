package verify

import (
	"bytes"
	"crypto/sha512"
	"encoding/base64"
	"encoding/json"

	"github.com/iRavenIO/aviary/go/record"
)

// Lost is the state of two headers of which the older one is among the blocks that an accepted restore gave up.
const Lost = "lost"

// passed is an object in the ledger that is no block, and that an accepted restore went past.
type passed struct {
	n      int64
	digest string
}

// begins is true for the block that begins its epoch.
func (b Block) begins() bool {
	return len(b.Entries) > 0 && b.Entries[0].Kind == kindEpoch && b.Entries[0].whole("from") == b.N
}

// restored is true for the block of an accepted restore.
func (b Block) restored() bool { return b.begins() && b.Entries[0].text("reason") == "restored" }

// passed gives the objects right before the block of a restore that the restore went past.
func (b Block) passed() (out []passed) {
	if !b.restored() {
		return nil
	}
	for _, one := range b.Entries[0].Value.Get("skipped").Items() {
		n, _ := one.Get("n").Whole()
		digest, _ := one.Get("digest").Text()
		out = append(out, passed{n, digest})
	}
	return out
}

// sayRestore says what a restore gave up.
func (r *Report) sayRestore(b Block) {
	if !b.restored() {
		return
	}
	r.say("block %d accepted a restore and began epoch %d: what the ledger held after block %d before that is given up", b.N, b.Epoch,
		b.N-1-int64(len(b.passed())))
	for _, one := range b.Entries[0].Value.Get("behind").Items() {
		epoch, _ := one.Get("epoch").Whole()
		n, _ := one.Get("n").Whole()
		hash, _ := one.Get("hash").Text()
		r.say("  a later block was known then: block %d of epoch %d, %s", n, epoch, hash)
	}
	for _, p := range b.passed() {
		r.say("  object %d is no block and was passed (%s): a real block may have stood there", p.n, p.digest)
	}
}

// past looks for the block whose restore went past the object at place i and all after it, and gives its place. It
// must name each of them with the hash of its bytes, and follow the last block.
func (c *chain) past(blocks [][]byte, read []Block, i int) (int, bool) {
	first := int64(1)
	if c.last != nil {
		first = c.last.N + 1
	}
	for j := i + 1; j < len(blocks); j++ {
		names := read[j].passed()
		if len(names) != j-i {
			continue
		}
		fits := true
		for k, p := range names {
			sum := sha512.Sum384(blocks[i+k])
			fits = fits && p.n == first+int64(k) && p.digest == record.Hash(sum).String()
		}
		if !fits {
			continue
		}
		trial := *c
		trial.r = &Report{}
		if trial.stands(read[j]) {
			return j, true
		}
	}
	return 0, false
}

// shownBlock reads a header from a file, and the entries when they stand beside it as the read routes give them.
func shownBlock(data []byte) (Block, error) {
	data = bytes.TrimSpace(data)
	var shown struct {
		Header  string   `json:"header"`
		Head    string   `json:"head"`
		Hashes  []string `json:"entry_hashes"`
		Entries []string `json:"entries"`
	}
	if json.Unmarshal(data, &shown) == nil && shown.Header+shown.Head != "" {
		data = []byte(shown.Header + shown.Head)
	}
	if signed, err := base64.StdEncoding.DecodeString(string(data)); err == nil {
		data = signed
	}
	h, err := ReadHeader(data)
	if err != nil {
		return Block{}, err
	}
	b := Block{Header: h}
	for _, text := range shown.Hashes {
		hash, ok := record.ParseHash(text)
		if !ok {
			return b, formless("an entry hash of block %d is no hash", h.N)
		}
		b.Hashes = append(b.Hashes, hash)
	}
	for _, text := range shown.Entries {
		e, err := ReadEntry([]byte(text))
		if err != nil {
			return b, err
		}
		b.Entries = append(b.Entries, e)
	}
	// Entries that are not those of the header say nothing.
	if len(b.Entries) > 0 && !b.entriesHold() {
		return b, formless("the entries beside the header of block %d are not those that it names", h.N)
	}
	return b, nil
}

// joins finds the way from one header to a later one through the given blocks. It gives the last one that it reached.
func joins(from, to Header, given []Block) (Header, bool) {
	at := from
	for at.N < to.N {
		var next *Header
		for i := range given {
			b := &given[i]
			if b.Prev == at.Hash && b.N == at.N+1+int64(len(b.passed())) && b.N <= to.N {
				next = &b.Header
				if b.Hash == to.Hash {
					break
				}
			}
		}
		if next == nil || next.At < at.At || next.Epoch < at.Epoch || next.Origin != at.Origin || next.Tenant != at.Tenant {
			return at, false
		}
		at = *next
	}
	return at, at.Hash == to.Hash
}

// gaveUp finds the block that began the epoch after that of old, when its restore gave old up and the block lies on the
// way to the newer header.
func gaveUp(old, newer Header, given []Block) (Block, bool) {
	for _, b := range given {
		if !b.restored() || b.Epoch <= old.Epoch || b.Epoch > newer.Epoch || old.N < b.N-int64(len(b.passed())) {
			continue
		}
		if _, ok := joins(b.Header, newer, given); ok {
			return b, true
		}
	}
	return Block{}, false
}
