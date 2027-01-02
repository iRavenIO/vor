package domain

// ClassChange is what a retention entry says of a class: its floor and its end in days, and the ground of it.
type ClassChange struct {
	Class string
	// From is the time in microseconds from which the entry says that it counts, or 0 when it names none. At is the time
	// of its block, which counts then.
	From, At int64
	// MaxDays is 0 when the class has no end by age.
	MinDays, MaxDays int64
	Ground           string
	// Block and Place say where the entry lies.
	Block int64
	Place int
}

// Counts gives the time from which the change counts.
func (c ClassChange) Counts() int64 {
	if c.From != 0 {
		return c.From
	}
	return c.At
}

// Hold is a hold that stands: nothing in its scope is deleted.
type Hold struct {
	ID, Scope string
	// Device is named by the scopes stream and sender, Stream by stream, and Ref, the reference of a person, by person.
	Device, Stream, Ref string
	// Block and Place say where its entry lies.
	Block int64
	Place int
	// Released says where the entry of its release lies, and is zero while the hold stands.
	Released Release
}

// Release is the end of a hold.
type Release struct {
	Hold  string
	Block int64
	Place int
}

// The scopes of a hold.
const (
	HoldStream = "stream"
	HoldSender = "sender"
	HoldPerson = "person"
	HoldTenant = "tenant"
)

// The states of a hold as it is shown.
const (
	HoldStands   = "stands"
	HoldReleased = "released"
)

// Covers tells whether a stream of a sender with this owner is in the scope of the hold.
func (h Hold) Covers(device, stream, owner string) bool {
	switch {
	case h.Scope == HoldStream && h.Device != "" && h.Stream != "":
		return h.Device == device && h.Stream == stream
	case h.Scope == HoldSender && h.Device != "":
		return h.Device == device
	case h.Scope == HoldPerson && h.Ref != "":
		return h.Ref == owner
	}
	// Everything, and also a scope that this version does not know or that names nothing: a hold is never read as less than it may be.
	return true
}
