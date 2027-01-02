package domain

// NoteChecked is what the command NoteCommand names when a check of the store is done.
const NoteChecked = "checked"

// CheckedName is the name under which the newest check is kept beside the settings.
const CheckedName = "checked"

// CheckNote says that the store was checked up to the block Through, and how many faults were found.
type CheckNote struct {
	V       int    `json:"v"`
	What    string `json:"what"`
	Through int64  `json:"through"`
	Faults  int64  `json:"faults"`
}
