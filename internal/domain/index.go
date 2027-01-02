package domain

import (
	"errors"

	"github.com/iRavenIO/vor/internal/event"
)

// ErrNoIndex says that no trace store is set, so there is no index. Vör works without one.
var ErrNoIndex = errors.New("vor: there is no index")

// IndexedRecord is what the index holds of one record: where it stands, and members from closed lists. Never content.
type IndexedRecord struct {
	Sender, Stream string
	Seq            int64
	// Hash16 is the first 16 bytes of the record's hash.
	Hash16 [16]byte
	// Ts is the time that the record says, in microseconds, or 0 for a record that says none.
	Ts                    int64
	Kind, Origin, Outcome string
}

// IndexedAct is an event act of a record: who asked for what, where, under which rule and with which result.
type IndexedAct struct {
	Sender, Stream string
	Seq, Ts        int64
	event.Done
}

// IndexedPart is the start or the end of a part of a run, out of an event of a record.
type IndexedPart struct {
	Sender, Stream string
	Seq, Ts        int64
	event.Part
}

// The findings over the events of runs.
const (
	// Unstarted is an end of a part of a run that nobody started.
	Unstarted = "unstarted"
	// Outside is an act of a run that is not in the list of tools that its start names.
	Outside = "outside_tools"
)

// Finding is what two events say and cannot both be right about, or what one of them misses. Part is 0 where it is of the whole
// run, and Action is that of an act.
type Finding struct {
	Run, Action string
	Part        int64
}

// IndexedSegment is what the index holds of one entry of the kind segment.
type IndexedSegment struct {
	Sender, Stream                      string
	First, Last                         int64
	Head, Object, ObjectHash, PlainHash string
	Key                                 string
	SealSeq, SealTs                     int64
	Ahead                               bool
	Class                               string
}

// IndexedEntry is what the index holds of any entry.
type IndexedEntry struct {
	// I is the place of the entry in its block, from 0.
	I                    int
	Kind, Sender, Stream string
}

// IndexedBlock is everything that the index holds of one block.
type IndexedBlock struct {
	// N is the number of the block, and At its time in microseconds.
	N, At    int64
	Records  []IndexedRecord
	Acts     []IndexedAct
	Parts    []IndexedPart
	Segments []IndexedSegment
	Entries  []IndexedEntry
	Accesses []IndexedAccess
	// Ended are the stretches that a tombstone of the block ends.
	Ended []IndexedEnd
}

// IndexedEnd names the records of a stream that a tombstone ends, from the first to Last. The index then holds nothing
// that came out of them.
type IndexedEnd struct {
	Sender, Stream string
	Last           int64
	// Open tells that the stream goes on: its records ended for their age.
	Open bool
}

// StreamOpen is the state of a stream that can still take records.
const StreamOpen = "open"

// StreamDeleted is the state of a stream that a tombstone ended.
const StreamDeleted = "deleted"
