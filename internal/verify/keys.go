package verify

import (
	"slices"

	"github.com/iRavenIO/aviary/go/record"
)

// RecordProven is the state of a run that the seals of its sender prove, while a receipt of it lies in an epoch whose keys
// were stolen or lost. A signature of such keys proves nothing by itself, so the time of receipt needs the full ledger.
const RecordProven = "record_proven"

// The reasons for which an epoch has other keys than the one before.
const (
	reasonChanged = "changed"
	reasonStolen  = "stolen"
	reasonLost    = "lost"
)

// begun is an epoch that a block began.
type begun struct {
	epoch, block int64
	reason       string
	keys         []record.PublicKey
	// previous are the ids of the keys before.
	previous []string
}

func begunBy(b Block) (begun, error) {
	e := b.Entries[0]
	keys, err := keysOf(e)
	out := begun{epoch: b.Epoch, block: b.N, reason: e.text("reason"), keys: keys}
	for _, one := range e.Value.Get("previous").Items() {
		id, _ := one.Text()
		out.previous = append(out.previous, id)
	}
	return out, err
}

func (b begun) ids() (out []string) {
	for _, k := range b.keys {
		out = append(out, k.ID())
	}
	return out
}

// of gives the keys of the epoch whose ids are among the allowed ones.
func (b begun) of(allowed []string) record.Keys {
	return record.KeysOf(slices.DeleteFunc(slices.Clone(b.keys), func(k record.PublicKey) bool { return !slices.Contains(allowed, k.ID()) })...)
}

// placed is a header in the order of the file, with how many objects were passed before it.
type placed struct {
	Header
	between int64
	// receipt is set for a block that shows when records of the run came.
	receipt bool
}

// trusted asks the given ids. Each header was checked under the keys that its own epoch names, which proves only that the
// file fits together. The ids prove the newest epoch, and its first block proves the keys of the one before when they were
// changed by routine or kept by a restore. It gives the epochs that are proven in this way, or false after a fault.
func (c *chain) trusted(ids []string, all []placed) (map[int64]bool, bool) {
	proven := map[int64]bool{}
	allowed := ids
	for i := len(c.begun) - 1; i >= 0; i-- {
		is := c.begun[i]
		keys := is.of(allowed)
		for _, h := range all {
			// With every key allowed the first check was this one.
			if h.Epoch == is.epoch && len(keys) < len(is.keys) && !h.SignedBy(keys) {
				c.r.fail(FaultReceipt, 0, h.N, "the header is not signed by the keys of Vör")
				return nil, false
			}
		}
		proven[is.epoch] = true
		if i == 0 {
			break
		}
		before := c.begun[i-1].ids()
		kept := is.reason == "restored" && alike(is.ids(), is.previous) && alike(before, is.previous)
		if is.reason != reasonChanged && !kept {
			break
		}
		allowed = is.previous
	}
	return proven, true
}

func alike(a, b []string) bool {
	return len(a) == len(b) && !slices.ContainsFunc(a, func(id string) bool { return !slices.Contains(b, id) })
}

// open gives the first receipt that nothing proves: it lies in an epoch that is not proven, and no chain of blocks without a
// gap joins it to one that is.
func open(all []placed, proven map[int64]bool) (placed, bool) {
	var out placed
	found := false
	counts := false
	for i := len(all) - 1; i >= 0; i-- {
		h := all[i]
		joined := false
		if counts && i+1 < len(all) {
			next := all[i+1]
			joined = next.Hash == h.Hash || (next.N == h.N+1+next.between && next.Prev == h.Hash)
		}
		counts = proven[h.Epoch] || joined
		if h.receipt && !counts {
			out, found = h, true
		}
	}
	return out, found
}

// sayRenewed says that a block brought new keys.
func (r *Report) sayRenewed(b Block) {
	if !b.begins() {
		return
	}
	switch reason := b.Entries[0].text("reason"); reason {
	case reasonChanged:
		r.say("block %d began epoch %d with new keys of Vör, by routine", b.N, b.Epoch)
	case reasonStolen, reasonLost:
		r.say("block %d began epoch %d with new keys of Vör, because those before were %s: what they signed counts only where the chain from "+
			"the newest header reaches it", b.N, b.Epoch, reason)
	}
}
