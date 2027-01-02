package domain

import "time"

// Note is what the ledger says of a note: the entry that names it, and the tombstone that ends it.
type Note struct {
	ID string
	// Block and Place are of the entry that names the note, and At is the time of its block.
	Block int64
	Place int
	At    time.Time
	// EndBlock is the block of the tombstone, or 0, and Ended its time.
	EndBlock int64
	Ended    time.Time
	// Removed is when a read found that the object is gone. The ledger does not say it.
	Removed time.Time
}
