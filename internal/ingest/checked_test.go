package ingest

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/vor/internal/ledger"
)

// The entry of a check names the state of the classes and the holds, which the verifier computes again.
func TestChecked_NamesTheState(t *testing.T) {
	w := newWaiting(t)
	for _, faults := range []int64{0, 2} {
		entry, err := w.c.Rules.Checked(t.Context(), 1, faults)
		require.NoError(t, err)
		_, err = w.c.Chain.Append(t.Context(), entry)
		require.NoError(t, err)
	}
	lines, _ := entriesOf(t, w.world, ledger.KindChecked)
	require.Len(t, lines, 2)
	require.Contains(t, lines[0], `"faults":0`)
	require.Contains(t, lines[1], `"faults":2`)
	report := w.verified()
	require.Equal(t, 0, report.Exit(), report.Verdict())
}
