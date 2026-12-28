package domain

// Commitment is what the ledger says about a reference: the hash of an opening, the newest block that has it, and the
// place in the block. The newest commitment of a reference is the one that counts.
type Commitment struct {
	Ref, Commit string
	Block       int64
	Place       int
}

// Erased is a reference that has a tombstone in the ledger, and the block of it.
type Erased struct {
	Ref   string
	Block int64
}
