package vor

import (
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/version/formstest"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/event"
	"github.com/iRavenIO/vor/internal/export"
	"github.com/iRavenIO/vor/internal/index"
	"github.com/iRavenIO/vor/internal/ingest"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/note"
	"github.com/iRavenIO/vor/internal/persons"
	"github.com/iRavenIO/vor/internal/segment"
)

// forms.txt names every form that Vör stores, with the number that the code writes. The kinds of entry come from the
// ledger's own table, so a kind that the code knows and the file does not fails here.
func TestForms_AgreeWithTheCode(t *testing.T) {
	forms := map[string]formstest.Form{
		"batch":          {Number: ingest.BatchForm},
		"block":          {Number: ledger.Form},
		"cache.vor.head": {Number: ingest.HintForm},
		"cmd.vor.index":  {Number: index.CommandForm},
		"cmd.vor.note":   {Number: domain.NoteForm},
		"file.evidence":  {Number: export.EvidenceForm},
		"object.key":     {Number: segment.KeyForm},
		"object.note":    {Number: note.Form},
		"object.opening": {Number: persons.OpeningForm},
		"object.segment": {Number: segment.Form},
	}
	for name, number := range ledger.Forms() {
		forms[name] = formstest.Form{Number: number}
	}
	for name, number := range event.Numbers() {
		forms[name] = formstest.Form{Number: number}
	}
	formstest.Check(t, ".", forms)
}

// writes.txt names the kinds of entry that this release writes, one to a line, in order. Each is a line of forms.txt.
func TestWrites_AgreeWithTheCode(t *testing.T) {
	text, err := os.ReadFile("writes.txt")
	require.NoError(t, err)
	listed := strings.Split(strings.TrimSuffix(string(text), "\n"), "\n")
	require.True(t, slices.IsSorted(listed), "writes.txt is sorted")
	writes := ledger.Writes()
	slices.Sort(writes)
	require.Equal(t, writes, listed, "the code writes other kinds than writes.txt says")
	known := ledger.Forms()
	for _, name := range listed {
		require.Contains(t, known, name, "a kind that is written is a kind that is read")
	}
}
