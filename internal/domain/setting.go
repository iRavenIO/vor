package domain

// Entered is what the newest entry says of a setting, of the version that writes, or of an alert, and the block of that entry.
type Entered struct {
	Value string
	Block int64
}
