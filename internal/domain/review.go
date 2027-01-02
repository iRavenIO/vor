package domain

// What a review covers, and what it found.
const (
	ReviewStream = "stream"
	ReviewSender = "sender"
	ReviewTenant = "tenant"

	ReviewClean    = "clean"
	ReviewFindings = "findings"
)

// Review is a row of a review. What it says stands in the ledger, in the entry at Place of Block.
type Review struct {
	Block                 int64
	Place                 int
	Scope, Device, Stream string
	// From and To are the time that it covers, in microseconds.
	From, To int64
	// Sender and Owner are the id of the reviewed sender and the reference of its owner. Only a list has them.
	Sender, Owner string
}

// ReviewsAsked says which reviews a list holds: those that cover something of a sender, of a stream, or of a time. An
// empty member and a 0 ask for all.
type ReviewsAsked struct {
	Device, Stream string
	From, To       int64
	// Block and Place are those of the last one of the page before.
	Block int64
	Place int
	Limit int
}
