package domain

// What somebody read, as the entry access of the ledger says it.
const (
	// AccessContent is a read of what records say.
	AccessContent = "content"
	// AccessExport and AccessCopy are a run and the whole ledger that were taken out.
	AccessExport = "export"
	AccessCopy   = "copy"
	// AccessVerify is a check of a run in place.
	AccessVerify = "verify"
	// AccessIdentity is a look at who a reference is. Nothing writes it yet.
	AccessIdentity = "identity"
	// AccessSession is the first request of a session of an auditor.
	AccessSession = "session"

	// AsMember and AsAuditor say in what role somebody read.
	AsMember  = "member"
	AsAuditor = "auditor"

	// RoleAuditor is the role of somebody from outside who reads for a time.
	RoleAuditor = "auditor"
)

// As says in what role somebody reads who has this role of Heimdall.
func As(role string) string {
	if role == RoleAuditor {
		return AsAuditor
	}
	return AsMember
}

// AccessNote is the command that somebody is about to read. It has the subject of NoteCommand, and What tells it from an
// ExportNote. Nothing is handed out before the ledger holds the entry with this id.
type AccessNote struct {
	V    int    `json:"v"`
	ID   string `json:"id"`
	What string `json:"what"`
	// Device and Stream are what is read, and From and To the records that were asked for, or 0 for all of them.
	Device string   `json:"device_id,omitempty"`
	Stream string   `json:"stream,omitempty"`
	From   int64    `json:"from,omitempty"`
	To     int64    `json:"to,omitempty"`
	By     ExportBy `json:"by"`
	// At is when it was sent, in milliseconds, and Head the newest block of the ledger at that time.
	At   int64 `json:"at"`
	Head int64 `json:"head"`
}

// IndexedAccess is what the index holds of an entry access: where it lies, and what a list is asked by.
type IndexedAccess struct {
	// I is the place of the entry in its block.
	I                        int
	ID, What, Sender, Stream string
	// Ref is the reference of who read, and For that of the user for whom a key did.
	Ref, For string
}

// AccessAt says where an entry access lies.
type AccessAt struct {
	ID    string
	Block int64
	Place int
}

// AccessAsked says which entries access a list holds. An empty member and a 0 ask for all. The times are in microseconds.
type AccessAsked struct {
	Device, Stream, Ref string
	From, To            int64
	// After is the last one of the page before.
	After AccessAt
	Limit int
}
