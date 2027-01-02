// Package verify holds the checks of a stored run that the query service and the verifier program share. It imports the
// standard library and go/record of Aviary, and nothing else.
package verify

import (
	"iter"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/event"
)

// States of a verdict.
const (
	// Proven: the run has ended, and nothing in it is wrong.
	Proven = "proven"
	// NotEnded: nothing is wrong up to the last record, and the run has no end yet.
	NotEnded = "not_ended"
	// Fault: something is wrong.
	Fault = "fault"
)

// Faults that the ledger shows, beside the kinds of go/record.
const (
	// FaultCover: the segment entries do not cover the records from 1 to the last without a gap or an overlap.
	FaultCover = "coverage"
	// FaultHead: an entry names another hash for its last record than the record has.
	FaultHead = "head"
	// FaultCount: there are more records, or fewer, than the entries say.
	FaultCount = "count"
)

// MaxRecords is the most that one check goes over.
const MaxRecords = 200_000

// Stretch is what one segment entry of the ledger says: the records it holds, the hash of the last, and its block.
type Stretch struct {
	First, Last int64
	Head        record.Hash
	Block       int64
}

// Run is a stored run with everything it is held against.
type Run struct {
	RunID, DeviceID string
	// Records are the stored lines from record 1 on, without their line feeds. They are gone over twice, the first time only to
	// the first record.
	Records iter.Seq[[]byte]
	// Seals of the run and of the installation log, oldest first, and the entries of the installation log.
	Seals   [][]byte
	Install []record.InstallEntry
	// Keys are the keys of the sender as the ledger has them. Policy is what a seal must carry.
	Keys   record.Keys
	Policy record.SealPolicy
	// Stretches are the segment entries of the stream in the order of the ledger.
	Stretches []Stretch
}

// Verdict is the answer.
type Verdict struct {
	State string
	// Records is how many records were gone over.
	Records int64
	// SealedThrough is the last record that a valid seal covers, or 0.
	SealedThrough int64
	// Kind says what is wrong, for a fault: a kind of go/record, or one of this package. Seq is the record where it was
	// found and Block the block of the entry that it was held against; 0 is none.
	Kind  string
	Seq   int64
	Block int64
	// Count is how many classes of faults there are.
	Count int
	// ClosedByCore: the end of the run was written by the core on the word of the place.
	ClosedByCore bool
	// Relayed is how many records of a service are the word of another system, up to the time when the service learned it.
	Relayed int
	// Unknown is how many members of events with a form, such as act, this program does not know. They are in the hash.
	Unknown int
}

func fault(kind string, seq, block int64, records int64) Verdict {
	return Verdict{State: Fault, Kind: kind, Seq: seq, Block: block, Records: records, Count: 1}
}

// SchemaOf gives the schema that a log has: that of its first record. It is the one of a service or else that of a run.
func SchemaOf(records iter.Seq[[]byte]) string {
	if records != nil {
		for line := range records {
			if first, err := record.Read(line); err == nil {
				if schema, _ := first.Get("schema").Text(); schema == record.SchemaService {
					return record.SchemaService
				}
			}
			break
		}
	}
	return record.Schema
}

// Check holds a stored run against the keys of its sender and against what the ledger says of it.
func Check(r Run) Verdict {
	stored := func(yield func(record.Stored) bool) {
		if r.Records == nil {
			return
		}
		for line := range r.Records {
			if !yield(record.Stored{Bytes: line}) {
				return
			}
		}
	}
	return Cover(record.Log{RunID: r.RunID, Schema: SchemaOf(r.Records), DeviceID: r.DeviceID, Records: stored, Seals: r.Seals, Install: r.Install, Keys: r.Keys,
		Policy: r.Policy}, r.Stretches)
}

// Cover verifies a log and holds it against the segment entries of the ledger: they must cover record 1 to the last
// without a gap or an overlap, and each must name the hash of its last record.
func Cover(log record.Log, stretches []Stretch) Verdict {
	// The entries first: each begins where the one before ended.
	next := int64(1)
	for _, s := range stretches {
		if s.First != next || s.Last < s.First {
			return fault(FaultCover, next, s.Block, 0)
		}
		next = s.Last + 1
	}
	last := next - 1
	// The records are gone over once: the verifier reads them, and on the way each head of an entry is compared.
	var wrong *Verdict
	seq, at, unknown := int64(0), 0, 0
	given := log.Records
	log.Records = func(yield func(record.Stored) bool) {
		if given == nil {
			return
		}
		for stored := range given {
			seq++
			if wrong == nil && seq > last {
				v := fault(FaultCount, seq, 0, seq)
				wrong = &v
			}
			for at < len(stretches) && stretches[at].Last < seq {
				at++
			}
			if wrong == nil && at < len(stretches) && stretches[at].Last == seq && record.HashOf(stored.Bytes) != stretches[at].Head {
				v := fault(FaultHead, seq, stretches[at].Block, seq)
				wrong = &v
			}
			if log.Schema == record.SchemaService {
				_, more := event.CheckRecord(stored.Bytes)
				unknown += more
			}
			if !yield(stored) {
				return
			}
		}
	}
	said := log.Verify()
	if wrong != nil {
		wrong.Records = seq
		return *wrong
	}
	if seq != last {
		return fault(FaultCount, seq+1, 0, seq)
	}
	out := Verdict{State: Proven, Records: seq, ClosedByCore: said.ClosedByCore, Relayed: said.Relayed, Unknown: unknown}
	if said.SealedThrough != nil {
		out.SealedThrough = *said.SealedThrough
	}
	ended := true
	for _, f := range said.Faults {
		// A run without an end is a state and no fault: the device may still be writing.
		if f.Kind == record.FaultNotEnded {
			ended = false
			continue
		}
		if out.Count == 0 {
			out.State, out.Kind = Fault, string(f.Kind)
			if f.Seq != nil {
				out.Seq = *f.Seq
			}
		}
		out.Count++
	}
	if out.State == Proven && !ended {
		out.State = NotEnded
	}
	return out
}

// InstallEntry gives an entry of an installation log from its body, which is all that Vör keeps of it, and its id, which
// is its place in the stream. Everything else in an entry is a copy of what the body says.
func InstallEntry(body []byte, id int64) (record.InstallEntry, bool) {
	said, err := record.Parse(body, record.MaxLine)
	if err != nil || said.Kind() != record.Object || id < 1 {
		return record.InstallEntry{}, false
	}
	kind, kinded := said.Get("kind").Text()
	ts, timed := said.Get("ts").Whole()
	if !kinded || !timed {
		return record.InstallEntry{}, false
	}
	out := record.InstallEntry{ID: id, Kind: kind, Ts: ts, Body: body, Hash: record.HashOf(body).String(), Prev: record.Hash{}.String()}
	if link := said.Get("prev_hash"); link.Kind() != record.Absent {
		out.Prev, _ = link.Text()
	}
	if of := said.Get("run_id"); of.Kind() != record.Absent {
		run, _ := of.Text()
		out.RunID = &run
	}
	return out, true
}
