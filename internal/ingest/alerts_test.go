package ingest

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/vor/internal/ledger"
)

// Somebody says what the cause of an alert was. The words lie beside the chain.
func TestNoteAlert(t *testing.T) {
	w := newWaiting(t)
	before := len(w.store.names(""))
	_, err := w.c.NoteAlert(t.Context(), ben, "vor.clock.odd", "a")
	require.Equal(t, "alert_not_found", codeOf(err))
	_, err = w.c.NoteAlert(t.Context(), ben, "vor.clock.off", "")
	require.Equal(t, "invalid_request", codeOf(err))
	require.Len(t, w.store.names(""), before)

	block, err := w.c.NoteAlert(t.Context(), ben, "vor.clock.off", "the time server was moved")
	require.NoError(t, err)
	lines, blocks := entriesOf(t, w.world, ledger.KindAlert)
	require.Equal(t, []int64{block}, blocks)
	require.Contains(t, lines[0], `"key":"vor.clock.off"`)
	require.NotContains(t, lines[0], "moved")
	require.NotContains(t, lines[0], "state")
	report := w.verified()
	require.Equal(t, 0, report.Exit(), report.Verdict())
}
