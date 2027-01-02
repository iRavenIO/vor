package verify

import (
	"bytes"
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
