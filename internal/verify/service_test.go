package verify

import (
	"bytes"
	"os"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/apitest"
)

func TestCheck_TheLogOfAService(t *testing.T) {
	const device, stream = "0190a1b2-c3d4-4e5f-8a6b-7c8d9e0f1a2b", "run_01JABCDEFGHJKMNPQRSTVWXYZ0"
	signers := apitest.SignersOf(t, 1)
	keys := record.KeysOf(signers[0].Public(), signers[1].Public())
	records, seals := apitest.ServiceLog(t, device, stream, 7, signers...)
	check := func(records [][]byte) Verdict {
		return Check(Run{RunID: stream, DeviceID: device, Records: slices.Values(records), Seals: seals, Keys: keys, Policy: record.PolicyHybrid,
			Stretches: []Stretch{{First: 1, Last: 7, Head: record.HashOf(records[6]), Block: 2}}})
	}
	require.Equal(t, Verdict{State: Proven, Records: 7, SealedThrough: 7, Relayed: 2}, check(records))

	changed := slices.Clone(records)
	changed[3] = bytes.Replace(records[3], []byte("usr_3"), []byte("usr_9"), 1)
	require.Equal(t, Fault, check(changed).State)

	// A record of a run does not belong into the log of a service.
	mixed := slices.Clone(records)
	mixed[3] = bytes.Replace(records[3], []byte(record.SchemaService), []byte(record.Schema), 1)
	require.Equal(t, Fault, check(mixed).State)
}

// The journal of a run is held against the digest that the place wrote down at its end.
func TestReport_TheJournalOfARun(t *testing.T) {
	all, err := os.ReadFile("../event/testdata/run-1.jsonl")
	require.NoError(t, err)
	journal, err := os.ReadFile("../event/testdata/journal.jsonl")
	require.NoError(t, err)
	lines := bytes.Split(bytes.TrimSpace(all), []byte("\n"))
	check := func(in RunFiles, lines ...[]byte) Report {
		var r Report
		ok := r.journal(in, record.Log{Records: func(yield func(record.Stored) bool) {
			for _, line := range lines {
				if !yield(record.Stored{Bytes: line}) {
					return
				}
			}
		}})
		require.Equal(t, r.Fault == nil, ok)
		return r
	}
	const run = "run_01KE0000000000000000000001"
	r := check(RunFiles{Journal: journal}, lines...)
	require.Equal(t, []string{"the journal is the one that " + run + " had at the end of part 3"}, r.Said)
	require.Nil(t, check(RunFiles{Journal: journal, Of: run, Part: 1}, lines...).Fault)

	changed := bytes.Replace(journal, []byte("write"), []byte("wrote"), 1)
	r = check(RunFiles{Journal: changed, Of: run}, lines...)
	require.Equal(t, FaultJournal, r.Fault.Kind)
	require.EqualValues(t, 6, r.Fault.Seq)
	require.Regexp(t, "^changed: at the end of part 3 of "+run+" it was sha384:[0-9a-f]{96}, and the file has sha384:[0-9a-f]{96}$", r.Fault.Detail)

	// Nobody wrote a digest down, or it is not clear which one is meant.
	require.Equal(t, FaultJournal, check(RunFiles{Journal: journal, Of: "run_x"}, lines...).Fault.Kind)
	require.Equal(t, FaultJournal, check(RunFiles{Journal: journal}, lines[0]).Fault.Kind)
	other := bytes.Replace(lines[3], []byte(run), []byte("run_01KE0000000000000000000002"), 1)
	require.Contains(t, check(RunFiles{Journal: journal}, lines[1], other).Fault.Detail, "several runs")
}
