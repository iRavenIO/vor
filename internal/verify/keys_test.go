package verify_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/apitest"
	"github.com/iRavenIO/vor/internal/verify"
)

// renew begins an epoch with new keys. The old ones sign its first block too, unless alone is set.
func (b *book) renew(seed byte, epoch int64, reason string, alone bool) {
	b.t.Helper()
	old := b.sign
	fresh := apitest.SignersOf(b.t, seed)
	var previous []record.Value
	for _, id := range idsOf(old) {
		previous = append(previous, record.TextValue(id))
	}
	b.change = func(_ int64, m map[string]record.Value) { m["epoch"] = record.WholeValue(epoch) }
	b.sign = fresh
	if !alone {
		b.sign = append(append([]record.Signer{}, old...), fresh...)
	}
	b.add(entry(text("kind", "epoch"), text("reason", reason), record.Field("keys", keysValue(fresh)),
		record.Field("previous", record.ArrayValue(previous...)), whole("from", int64(len(b.pages)+1))))
	b.sign = fresh
}

// only keeps the blocks of these numbers in an evidence file.
func (e *evidence) only(numbers ...int) *evidence {
	var kept []shown
	for _, n := range numbers {
		kept = append(kept, e.blocks[n-1])
	}
	e.blocks = kept
	return e
}

// What the evidence of a run from before a change of the keys is worth, when only the new ids are given.
func TestRun_AfterNewKeys(t *testing.T) {
	const late = "record proven, time of receipt needs the full ledger"
	for name, of := range map[string]struct {
		reason  string
		show    []int
		verdict string
		exit    int
	}{
		"changed":                            {"changed", []int{1, 2, 4, 6}, "proven", 0},
		"stolen":                             {"stolen", []int{1, 2, 4, 6}, late, 3},
		"lost":                               {"lost", []int{1, 2, 4, 6}, late, 3},
		"stolen, and every block is there":   {"stolen", []int{1, 2, 3, 4, 5, 6}, "proven", 0},
		"stolen, and one receipt is not met": {"stolen", []int{1, 2, 4, 5, 6}, late, 3},
	} {
		for _, ended := range []bool{true, false} {
			t.Run(name, func(t *testing.T) {
				s, b, in := exported(t, ended)
				b.add(entry(text("kind", "idle")))
				b.renew(5, 2, of.reason, of.reason == "lost")
				b.add(entry(text("kind", "idle")))
				in.Evidence, in.VorKeys = b.evidence(device, s.run).only(of.show...).bytes(t), idsOf(b.sign)
				r := check(t, in)
				if of.verdict == "proven" {
					require.Equal(t, map[bool]string{true: verify.Proven, false: verify.NotEnded}[ended], r.State, r.Verdict())
				} else {
					require.Equal(t, of.verdict, r.Verdict())
				}
				require.Equal(t, of.exit, r.Exit())
				full, err := verify.CheckLedger(b.files(), in.VorKeys, nil)
				require.NoError(t, err)
				require.Equal(t, verify.Proven, full.State, full.Verdict())

				// The old ids prove nothing any more, also beside the new ones.
				in.VorKeys = append(in.VorKeys, idsOf(apitest.SignersOf(t, vorSeed))...)
				require.Equal(t, of.exit, check(t, in).Exit())
				in.VorKeys = idsOf(apitest.SignersOf(t, vorSeed))
				faulted(t, check(t, in), verify.FaultReceipt)
			})
		}
	}
}

// Two changes: a theft in between ends what the keys before it prove, whatever came after.
func TestRun_AfterSeveralNewKeys(t *testing.T) {
	for reasons, exit := range map[[2]string]int{{"changed", "changed"}: 0, {"stolen", "changed"}: 3, {"changed", "stolen"}: 3} {
		s, b, in := exported(t, true)
		b.add(entry(text("kind", "idle")))
		b.renew(5, 2, reasons[0], false)
		b.add(entry(text("kind", "idle")))
		b.renew(7, 3, reasons[1], false)
		all := b.evidence(device, s.run)
		in.Evidence, in.VorKeys = all.only(1, 2, 4, 6, 8).bytes(t), idsOf(b.sign)
		require.Equal(t, exit, check(t, in).Exit(), reasons)
		// The block of the first change is left out of the file.
		hidden := b.evidence(device, s.run).only(1, 2, 4, 8)
		in.Evidence = hidden.bytes(t)
		faulted(t, check(t, in), verify.FaultReceipt)
	}
}

// New keys that the old ones did not sign are refused, and so is a block of the old keys after the new ones came.
func TestLedger_NewKeys(t *testing.T) {
	_, b, _ := exported(t, true)
	old := b.sign
	b.renew(5, 2, "stolen", true)
	r, err := verify.CheckLedger(b.files(), idsOf(b.sign), nil)
	require.NoError(t, err)
	faulted(t, r, verify.FaultReceipt)

	_, b, _ = exported(t, true)
	b.renew(5, 2, "changed", false)
	fresh := b.sign
	b.sign = old
	b.add(entry(text("kind", "idle")))
	r, err = verify.CheckLedger(b.files(), idsOf(fresh), nil)
	require.NoError(t, err)
	faulted(t, r, verify.FaultReceipt)
	r, err = verify.CheckLedger(b.files(), append(idsOf(fresh), idsOf(old)...), nil)
	require.NoError(t, err)
	faulted(t, r, verify.FaultReceipt)
}
