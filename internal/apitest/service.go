package apitest

import (
	"fmt"
	"testing"
	"time"

	"github.com/iRavenIO/aviary/go/record"
)

// ServiceLog gives n records of the log of a service, and a seal over the last one. Every third record is the word of
// another system.
func ServiceLog(t testing.TB, device, stream string, n int, signers ...record.Signer) (records, seals [][]byte) {
	t.Helper()
	var head record.Hash
	now := time.Now().UnixMicro()
	for i := range n {
		e := record.ServiceEvent{DeviceID: device, Stream: stream, Seq: int64(i) + 1, Prev: head, Ts: now + int64(i), SeenTs: now + int64(i),
			EventID: fmt.Sprintf("0192f0c4-7b3a-7c1e-8a52-%012x", i), Action: "role.changed-by-an-administrator", Outcome: "ok",
			Trust: record.TrustService, Source: "heimdall", Targets: []record.Target{{Type: "user", ID: fmt.Sprint("usr_", i)}}}
		if i%3 == 2 {
			e.Trust, e.Source, e.SourceID = record.TrustRelayed, "directory", fmt.Sprint("audit/", i)
		}
		made, err := e.Make()
		if err != nil {
			t.Fatal(err)
		}
		records, head = append(records, made.Bytes), made.Hash
	}
	seal, err := record.Seal{DeviceID: device, Scope: record.ScopeRun, RunID: stream, Head: head, Seq: int64(n), Ts: now + int64(n),
		Policy: record.PolicyHybrid}.Sign(signers...)
	if err != nil {
		t.Fatal(err)
	}
	return records, append(seals, seal)
}
