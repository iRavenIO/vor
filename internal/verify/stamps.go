package verify

import (
	"crypto/x509"
	"encoding/base64"
	"fmt"
	"strings"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/stamp"
)

// FaultStamp: a time stamp is not over the block that its entry names, or its token does not verify under the given
// certificates.
const FaultStamp = "stamp"

const (
	kindTimestamp = "timestamp"
	formRFC3161   = "rfc3161"
	ownClock      = "the installation's own clock"
)

// stamped is a token that verified.
type stamped struct {
	// over is the block that the token is over, and in the one that holds its entry.
	over, in record.Hash
	n        int64
	time     time.Time
	by       string
}

func (s stamped) at() string { return when(s.time.UnixMicro()) + ", by " + s.by }

// stamps are the time stamps that a walk over blocks met.
type stamps struct {
	// authorities are the certificates that the caller gave. Without one no token is read.
	authorities []*x509.Certificate
	good        []stamped
	unread      int
	// seen are the blocks of the walk, by their hash.
	seen map[record.Hash]bool
}

// tokenOver gives the token of an entry and the hash of the block that it is over.
func tokenOver(e Entry) (token []byte, over record.Hash, ok bool) {
	over, ok = record.ParseHash(e.text("hash"))
	token, err := base64.StdEncoding.DecodeString(e.text("token"))
	return token, over, ok && err == nil
}

// stamp checks the time stamps of a block.
func (c *chain) stamp(b Block) bool {
	for _, e := range b.Entries {
		if e.Kind != kindTimestamp {
			continue
		}
		n := e.whole("n")
		token, over, ok := tokenOver(e)
		switch {
		case !ok:
			c.r.fail(FaultStamp, 0, b.N, "the entry of a time stamp holds no hash or no token")
			return false
		case n >= b.N:
			c.r.fail(FaultStamp, 0, b.N, "a time stamp names block %d, which does not come before its own", n)
			return false
		case c.whole && !c.stamps.seen[over]:
			c.r.fail(FaultStamp, 0, b.N, "a time stamp names block %d with a hash that no block before it has", n)
			return false
		case len(c.stamps.authorities) == 0 || e.text("form") != formRFC3161:
			c.stamps.unread++
			continue
		}
		is, err := stamp.Parse(token)
		if err == nil {
			// The clock of the installation is not asked: the token is there to say what that clock cannot.
			var cert *x509.Certificate
			if cert, err = is.Verify(stamp.Check{Imprint: over[:], Chain: c.stamps.authorities, Now: is.Time}); err == nil {
				c.stamps.good = append(c.stamps.good, stamped{over: over, in: b.Hash, n: n, time: is.Time, by: nameOf(cert)})
				c.acts.stamped = append(c.acts.stamped, b.N)
				continue
			}
		}
		c.r.fail(FaultStamp, 0, b.N, "the time stamp over block %d does not hold: %s", n, strings.TrimPrefix(err.Error(), "stamp: "))
		return false
	}
	c.stamps.seen[b.Hash] = true
	return true
}

// nameOf names an authority by its signing certificate.
func nameOf(cert *x509.Certificate) string {
	name := cert.Subject.CommonName
	if name == "" {
		name = cert.Subject.String()
	}
	return fmt.Sprintf("%q", name)
}

// held says between which two times the receipts of a run were made. Such a time counts only where the headers join the
// stamp to the receipts without a gap: across a gap only the signatures of Vör would speak for the order, and whoever
// holds its keys could write another one. So the receipts themselves must lie in one such stretch.
func (c *chain) held(all []placed) {
	at := map[record.Hash]int{}
	// part numbers the stretches of headers without a gap.
	part := make([]int, len(all))
	first, last := -1, -1
	for i, h := range all {
		if i > 0 {
			part[i] = part[i-1]
			if h.Hash != all[i-1].Hash && h.Prev != all[i-1].Hash {
				part[i]++
			}
		}
		at[h.Hash] = i
		if h.receipt {
			if first < 0 {
				first = i
			}
			last = i
		}
	}
	if first < 0 {
		c.ownTime()
		return
	}
	var after, before *stamped
	apart, whole := 0, part[first] == part[last]
	for i := range c.stamps.good {
		s := &c.stamps.good[i]
		used := false
		if in, ok := at[s.in]; ok && whole && in < first && part[in] == part[first] {
			used = true
			if after == nil || s.time.After(after.time) {
				after = s
			}
		}
		if over, ok := at[s.over]; ok && whole && over >= last && part[over] == part[last] {
			used = true
			if before == nil || s.time.Before(before.time) {
				before = s
			}
		}
		// One that lies between the receipts of the run is no bound for all of them.
		if in, ok := at[s.in]; !used && ok && (!whole || in < first || in > last) {
			apart++
		}
	}
	switch {
	case after != nil && before != nil && after.by == before.by:
		c.r.say("held after %s and before %s", when(after.time.UnixMicro()), before.at())
	case after != nil && before != nil:
		c.r.say("held after %s, and before %s", after.at(), before.at())
	case after != nil:
		c.r.say("held after %s. Until when is known by %s alone", after.at(), ownClock)
	case before != nil:
		c.r.say("held before %s. Since when is known by %s alone", before.at(), ownClock)
	default:
		c.ownTime()
	}
	if apart > 0 {
		c.r.say("time stamps that the headers shown do not join to the records without a gap: %d. A full copy of the ledger joins them", apart)
	}
	c.unreadStamps()
}

// ownTime says that no authority speaks for the times of the answer.
func (c *chain) ownTime() { c.r.say("time: by %s", ownClock) }

func (c *chain) unreadStamps() {
	if c.stamps.unread > 0 {
		c.r.say("time stamps whose token was not checked, for want of a certificate or because this version does not know the form: %d", c.stamps.unread)
	}
}

// stampsHeld says what the time stamps of a whole ledger prove.
func (c *chain) stampsHeld() {
	if n := len(c.stamps.good); n > 0 {
		newest := c.stamps.good[0]
		for _, s := range c.stamps.good {
			if s.n > newest.n {
				newest = s
			}
		}
		c.r.say("%d time stamps hold: the blocks up to %d were there before %s", n, newest.n, newest.at())
	} else {
		c.ownTime()
	}
	c.unreadStamps()
}

// Stamp finds the first time stamp over block n in a copy of the ledger. It gives the token and the hash that the token is
// over, so that another program can check them. It checks nothing but that the two belong to that block.
func Stamp(blocks [][]byte, n int64) (token []byte, over record.Hash, err error) {
	var of *Block
	for _, data := range blocks {
		b, err := ReadBlock(data)
		if err != nil {
			return nil, over, err
		}
		if b.N == n {
			of = &b
		}
		for _, e := range b.Entries {
			if of == nil || e.Kind != kindTimestamp || e.whole("n") != n {
				continue
			}
			token, over, ok := tokenOver(e)
			if !ok || over != of.Hash {
				return nil, over, fmt.Errorf("the time stamp in block %d is not over block %d of this copy", b.N, n)
			}
			return token, over, nil
		}
	}
	if of == nil {
		return nil, over, fmt.Errorf("the copy has no block %d", n)
	}
	return nil, over, fmt.Errorf("no time stamp names block %d", n)
}
