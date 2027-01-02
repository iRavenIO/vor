package verify_test

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/apitest"
	"github.com/iRavenIO/vor/internal/verify"
)

const device = "0b0e7a52-6a0c-4f1e-9d57-2f3b1c6d8e90"

// stored is what Vör holds of a run: the records, the seals of the run and of the installation log, the entries of the
// installation log, and the stretches that the ledger names.
func stored(t *testing.T, d *apitest.Sender, run string, last int64, cuts ...int64) verify.Run {
	t.Helper()
	records, seals := d.Lines(t, run, 1, last)
	entries, installSeals := d.Entries(t, 1, 0)
	out := verify.Run{RunID: run, DeviceID: d.Device, Records: slices.Values(records), Seals: append(seals, installSeals...),
		Install: entries, Keys: d.Keys(), Policy: record.PolicyHybrid}
	first := int64(1)
	for i, last := range append(cuts, last) {
		out.Stretches = append(out.Stretches, verify.Stretch{First: first, Last: last, Head: record.HashOf(records[last-1]), Block: int64(i + 2)})
		first = last + 1
	}
	return out
}

func sent(t *testing.T) (*apitest.Sender, string) {
	t.Helper()
	d := apitest.NewSender(t, device, 1)
	run := d.NewRun(t)
	d.Add(t, run, 3)
	d.Seal(t, run)
	d.Add(t, run, 2)
	return d, run
}

func TestCheck_AnEndedRunIsProven(t *testing.T) {
	d, run := sent(t)
	last := d.End(t, run)
	is := verify.Check(stored(t, d, run, last, 5))
	require.Equal(t, verify.Verdict{State: verify.Proven, Records: last, SealedThrough: last}, is)
	// However the ledger cut it.
	is = verify.Check(stored(t, d, run, last, 1, 2, 7))
	require.Equal(t, verify.Proven, is.State)
}

func TestCheck_ALiveRunIsNotEnded(t *testing.T) {
	d, run := sent(t)
	last := d.Seal(t, run)
	is := verify.Check(stored(t, d, run, last, 5))
	require.Equal(t, verify.NotEnded, is.State, is)
	require.Equal(t, last, is.Records)
	require.Equal(t, last, is.SealedThrough)
	require.Zero(t, is.Count)
}

func TestCheck_Faults(t *testing.T) {
	d, run := sent(t)
	last := d.End(t, run)
	good := func() verify.Run { return stored(t, d, run, last, 5) }
	lines := func(r verify.Run) [][]byte { return slices.Collect(r.Records) }

	// A record that was changed where it lies.
	r := good()
	all := lines(r)
	all[1] = append([]byte{}, all[1]...)
	all[1][len(all[1])-3] ^= 1
	r.Records = slices.Values(all)
	is := verify.Check(r)
	require.Equal(t, verify.Fault, is.State)
	// The chain shows it at the record after: that one names the hash of what record 2 was.
	require.Equal(t, string(record.FaultLink), is.Kind)
	require.EqualValues(t, 3, is.Seq)

	// A record that is gone from the end, and one that is gone from the middle.
	r = good()
	r.Records = slices.Values(lines(good())[:last-1])
	is = verify.Check(r)
	require.Equal(t, verify.Fault, is.State)
	require.Equal(t, verify.FaultCount, is.Kind)
	require.Equal(t, last, is.Seq)
	r = good()
	all = lines(good())
	r.Records = slices.Values(append(all[:2:2], all[3:]...))
	is = verify.Check(r)
	require.Equal(t, verify.Fault, is.State)

	// A record more than the ledger names.
	r = good()
	r.Stretches = r.Stretches[:1]
	is = verify.Check(r)
	require.Equal(t, verify.FaultCount, is.Kind)
	require.EqualValues(t, 6, is.Seq)

	// The entries leave a gap, overlap, or do not begin at the first record.
	for name, change := range map[string]func(r *verify.Run){
		"gap":     func(r *verify.Run) { r.Stretches[1].First++ },
		"overlap": func(r *verify.Run) { r.Stretches[1].First-- },
		"late":    func(r *verify.Run) { r.Stretches = r.Stretches[1:] },
		"turned":  func(r *verify.Run) { r.Stretches[1].Last = r.Stretches[1].First - 1 },
	} {
		r = good()
		change(&r)
		is = verify.Check(r)
		require.Equal(t, verify.Fault, is.State, name)
		require.Equal(t, verify.FaultCover, is.Kind, name)
		require.NotZero(t, is.Block, name)
	}

	// An entry names another head than the record has.
	r = good()
	r.Stretches[0].Head = record.HashOf([]byte("another record"))
	is = verify.Check(r)
	require.Equal(t, verify.FaultHead, is.Kind)
	require.EqualValues(t, 5, is.Seq)
	require.EqualValues(t, 2, is.Block)

	// The keys of another sender: no seal holds.
	r = good()
	r.Keys = apitest.NewSender(t, device, 2).Keys()
	is = verify.Check(r)
	require.Equal(t, verify.Fault, is.State)
	require.Contains(t, is.Kind, "seal")

	// Nothing at all is a fault too: the zero verdict of a lost error must never read as proven.
	is = verify.Check(verify.Run{RunID: run, DeviceID: device, Keys: d.Keys(), Policy: record.PolicyHybrid})
	require.NotEqual(t, verify.Proven, is.State)
}

// An entry of the installation log comes back from its body as the device wrote it.
func TestEntry(t *testing.T) {
	d, run := sent(t)
	d.End(t, run)
	entries, _ := d.Entries(t, 1, 0)
	require.NotEmpty(t, entries)
	for _, want := range entries {
		got, ok := verify.InstallEntry(want.Body, want.ID)
		require.True(t, ok)
		require.Equal(t, want, got)
	}
	for _, none := range [][]byte{nil, []byte("entry"), []byte(`[]`), []byte(`{"kind":"run-head"}`), []byte(`{"ts":1}`)} {
		_, ok := verify.InstallEntry(none, 1)
		require.False(t, ok, string(none))
	}
	_, ok := verify.InstallEntry(entries[0].Body, 0)
	require.False(t, ok)
}
