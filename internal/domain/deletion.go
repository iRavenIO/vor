package domain

import "time"

// Deletion is a tombstone of the ledger as the table holds it: the records first to last of a stream ended.
type Deletion struct {
	// ID is made from the block and the place of the entry, so every copy gives the same one.
	ID             string
	Device, Stream string
	First, Last    int64
	Cause          string
	// Said is the hash of the reason, Note the id of its text beside the chain, and By the reference of who acted.
	Said, Note, By string
	Block          int64
	Place          int
	// At is the time of the block.
	At time.Time
	// Removed is when a read found the data keys gone, and zero until then.
	Removed time.Time
}

// The states of a deletion as it is shown.
const (
	// DeletionBegun: the ledger has the tombstone, and a data key may still be in the store.
	DeletionBegun = "begun"
	// DeletionRemoved: no data key is in the store. A copy of the store may still hold one until the day that is named.
	DeletionRemoved = "removed"
	// DeletionComplete: that day has passed.
	DeletionComplete = "complete"
)

// The causes of a tombstone.
const (
	CauseRequest   = "request"
	CauseRetention = "retention"
	CauseErasure   = "erasure"
)
