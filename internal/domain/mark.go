package domain

// Mark names the newest block of the ledger that a copy has written or read.
type Mark struct {
	Epoch int64
	N     int64
	Hash  string
}
