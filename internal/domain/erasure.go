package domain

// ErasureAsked is an entry erasure: somebody asked that the person behind Ref is erased.
type ErasureAsked struct {
	Ref string
	// Said is the hash of why, and Note the text beside the chain.
	Said, Note string
	Block      int64
	// By is who accepted the restore that gave the entry up, and empty for an entry that stands.
	By string
}
