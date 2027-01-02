package domain

import "slices"

// The states of a sender.
const (
	SenderPending = "pending"
	SenderActive  = "active"
	SenderRetired = "retired"
	// SenderForked is an active sender of which one stream or more showed a second history. Its other streams go on.
	SenderForked = "forked"
)

// DefaultClass is the retention class that always exists.
const DefaultClass = "default"

// SenderSorts say what a sender is. The first one is meant when nobody says.
var SenderSorts = []string{"device", "core", "service", "collector"}

// Sender is one writer of chains, as the ledger says.
type Sender struct {
	ID, DeviceID string
	// Owner is the reference of the user or the key that enrolled it.
	Owner, Sort, State string
	// Class is empty until the approval, and Previous where no older sender is linked.
	Class, Previous string
	// Next is the class that it was moved to, and NextFrom the time in microseconds from which that counts. Both are empty
	// when it was never moved, or when the move was withdrawn.
	Next     string
	NextFrom int64
	// Keys are the public keys that count now, by algorithm. Past are those before them, the oldest pair first.
	Keys, Past []SenderKey
	// Block is the block of the enrolment. The time of it is in the id.
	Block int64
}

// SenderKey is a public key of a sender, which counts from a block on. Until is the block from which others count, and 0
// while none do.
type SenderKey struct {
	Alg, ID string
	Public  []byte
	From    int64
	Until   int64
}

// Pairs gives every pair of keys, the oldest first.
func (s Sender) Pairs() (out [][]SenderKey) {
	for i := 0; i+1 < len(s.Past); i += 2 {
		out = append(out, s.Past[i:i+2])
	}
	return append(out, s.Keys)
}

// AllKeys gives the keys of every pair, the oldest pair first.
func (s Sender) AllKeys() []SenderKey { return slices.Concat(s.Past, s.Keys) }

// ClassAt gives the class that counts for what is received at a time.
func (s Sender) ClassAt(at int64) string {
	if s.Next != "" && s.NextFrom <= at {
		return s.Next
	}
	return s.Class
}

// KeyIDs are the ids of the keys, in their order.
func (s Sender) KeyIDs() []string {
	out := make([]string, len(s.Keys))
	for i, k := range s.Keys {
		out[i] = k.ID
	}
	return out
}
