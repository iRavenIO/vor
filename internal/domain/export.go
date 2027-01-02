package domain

// The states of an export.
const (
	// ExportPending: it was asked for, and its files are not there yet.
	ExportPending = "pending"
	// ExportMade: the files are there, and the ledger has not yet said that it was made.
	ExportMade = "made"
	// ExportReady: the ledger has its entry, and the files can be fetched.
	ExportReady = "ready"
	// ExportFailed: the files could not be made.
	ExportFailed = "failed"
	// ExportRemoved: the files were removed after their time.
	ExportRemoved = "removed"
)

const (
	// NoteCommand is the subject of the command that says that the files of an export were made, and NoteForm the number
	// of its form in forms.txt.
	NoteCommand = "odin.cmd.vor.note"
	NoteForm    = 1
)

// ExportNote is what that command says. Device and Stream are empty for a copy of the ledger.
type ExportNote struct {
	V      int    `json:"v"`
	ID     string `json:"id"`
	Device string `json:"device_id,omitempty"`
	Stream string `json:"stream,omitempty"`
	// File is the SHA-384 hash of the run file, or of the copy of the ledger, or of the manifest of an evidence package.
	File string   `json:"file_sha384"`
	By   ExportBy `json:"by"`
}

// ExportBy is who asked for an export: a user, or a key, which may act for a user. It lives in the command only. The
// ledger and the tables hold a reference.
type ExportBy struct {
	Kind string `json:"kind"`
	User string `json:"user,omitempty"`
	Key  string `json:"key,omitempty"`
	// As is AsMember or AsAuditor. Empty, as a service before the auditors wrote it, it is AsMember.
	As string `json:"as,omitempty"`
}

// Export is one export: of a run, or of the whole ledger.
type Export struct {
	ID, State string
	// By is the reference of who asked, once the ledger has its entry.
	By string
	// Sender, Device and Stream name the run, and are empty for a copy of the ledger.
	Sender, Device, Stream string
	// Evidence is what an evidence package was asked for, and nil for every other export.
	Evidence *EvidenceAsked
	Files    []ExportFile
	// Head is the newest block when the files were made, and Block the block of the entry.
	Head, Block int64
	// Asked and Changed are times in milliseconds.
	Asked, Changed int64
}

// EvidenceAsked is the period of an evidence package, in microseconds, and what else goes into it.
type EvidenceAsked struct {
	From    int64    `json:"from"`
	To      int64    `json:"to"`
	Samples []Sample `json:"samples,omitempty"`
	// Identities asks for who the references in the package are.
	Identities bool `json:"identities,omitempty"`
}

// Sample is a stream whose two export files go into an evidence package.
type Sample struct {
	Sender string `json:"sender"`
	Stream string `json:"stream"`
}

// ExportFile is a file of an export. Hash is the SHA-384 hash of its bytes, written sha384: and 96 hex characters.
type ExportFile struct {
	Name  string `json:"name"`
	Key   string `json:"key"`
	Hash  string `json:"sha384"`
	Bytes int64  `json:"bytes"`
}
