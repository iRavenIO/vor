package domain

import "time"

// Asked is a deletion that one person asked for and that waits for a second one.
type Asked struct {
	ID, Sender, Device, Stream string
	// Sealed holds who asked and why.
	Sealed   string
	At, Ends time.Time
}

// DeletionAsked is the state of a deletion that waits for a second person. The ledger has nothing of it.
const DeletionAsked = "asked"
