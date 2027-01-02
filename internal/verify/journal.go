package verify

import (
	"crypto/sha512"
	"encoding/hex"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/event"
)

// FaultJournal says that the account of a run is not the one whose digest the place wrote down at its end, or that there is no
// such digest.
const FaultJournal = "journal"

// journal holds the account of a run against the digest that the place read at its end. The log was checked before.
func (r *Report) journal(in RunFiles, log record.Log) bool {
	var of event.Part
	at, seq := int64(0), int64(0)
	for stored := range log.Records {
		seq++
		one, err := record.Read(stored.Bytes)
		if err != nil {
			continue
		}
		part, ok := event.ReadPart(one)
		if !ok || !part.Ended || in.Of != "" && part.Run != in.Of || in.Part > 0 && part.Part != in.Part {
			continue
		}
		if in.Of == "" && at > 0 && part.Run != of.Run {
			r.fail(FaultJournal, seq, 0, "the log has the ends of several runs: say of which one the journal is")
			return false
		}
		if part.Part >= of.Part {
			of, at = part, seq
		}
	}
	if at == 0 || of.JournalDigest == "" {
		r.fail(FaultJournal, at, 0, "no run.ended of the log names the digest of this journal")
		return false
	}
	sum := sha512.Sum384(in.Journal)
	if is := "sha384:" + hex.EncodeToString(sum[:]); is != of.JournalDigest {
		r.fail(FaultJournal, at, 0, "changed: at the end of part %d of %s it was %s, and the file has %s", of.Part, of.Run, of.JournalDigest, is)
		return false
	}
	r.say("the journal is the one that %s had at the end of part %d", of.Run, of.Part)
	return true
}
