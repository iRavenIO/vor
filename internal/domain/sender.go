package domain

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
	// Keys are the public keys, by algorithm.
	Keys []SenderKey
	// Block is the block of the enrolment. The time of it is in the id.
	Block int64
}

// SenderKey is a public key of a sender, which counts from a block on.
type SenderKey struct {
	Alg, ID string
	Public  []byte
	From    int64
}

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
