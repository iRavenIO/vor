package ingest

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

// exported are the rows of the exports, in memory.
type exported struct {
	rows map[string]domain.Export
	// deaf makes the next Entered fail, as when the program stops after the block was written.
	deaf bool
	down bool
}

func (x *exported) One(_ context.Context, id string) (domain.Export, bool, error) {
	if x.down {
		return domain.Export{}, false, errDown
	}
	e, ok := x.rows[id]
	return e, ok, nil
}

func (x *exported) Entered(_ context.Context, id, by string, block int64) error {
	if x.deaf {
		x.deaf = false
		return errDown
	}
	e := x.rows[id]
	if e.State == domain.ExportMade {
		e.State, e.By, e.Block = domain.ExportReady, by, block
		x.rows[id] = e
	}
	return nil
}

type exporting struct {
	w    *world
	c    *copyOf
	rows *exported
	x    *Exporter
}

func newExporting(t *testing.T) *exporting {
	w := newWorld(t)
	c := w.copy()
	rows := &exported{rows: map[string]domain.Export{}}
	return &exporting{w: w, c: c, rows: rows, x: &Exporter{Exports: rows, People: c.people, Ledger: c.Ledger, Blocks: w.reader(), Events: w.told}}
}

const (
	exportRun  = "run_01JABCDEFGHJKMNPQRSTVWXYZ0"
	exportFile = "sha384:" + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
)

// made puts an export into the tables whose files are there, and gives the command of it.
func (e *exporting) made(whole bool) domain.ExportNote {
	e.w.t.Helper()
	head := int64(0)
	require.NoError(e.w.t, e.w.reader().Blocks(e.w.t.Context(), 0, func(b *ledger.Block) error { head = b.N; return nil }))
	row := domain.Export{ID: ids.New("vxp"), State: domain.ExportMade, Files: []domain.ExportFile{{Name: "a", Hash: exportFile}}, Head: head}
	if !whole {
		row.Sender, row.Device, row.Stream = "snd_"+ids.New("snd")[4:], device(7), exportRun
	}
	e.rows.rows[row.ID] = row
	return domain.ExportNote{V: domain.NoteForm, ID: row.ID, Device: row.Device, Stream: row.Stream, File: exportFile,
		By: domain.ExportBy{Kind: "user", User: "usr_" + ids.New("usr")[4:]}}
}

// entries gives the entries export of the ledger, with their blocks.
func (e *exporting) entries() (lines []string, blocks []int64) {
	e.w.t.Helper()
	return entriesOf(e.w.t, e.w, ledger.KindExport)
}

// entriesOf gives the entries of one kind, with their blocks.
func entriesOf(t *testing.T, w *world, kind string) (lines []string, blocks []int64) {
	t.Helper()
	require.NoError(t, w.reader().Blocks(t.Context(), 0, func(b *ledger.Block) error {
		for _, entry := range b.Entries {
			if entry.Kind == kind {
				lines, blocks = append(lines, string(entry.Line)), append(blocks, b.N)
			}
		}
		return nil
	}))
	return lines, blocks
}

// An evidence package is no copy of the ledger. With the openings its entry says so, and the trace says it too.
func TestNote_AnEvidencePackage(t *testing.T) {
	for _, known := range []bool{false, true} {
		e := newExporting(t)
		note := e.made(true)
		row := e.rows.rows[note.ID]
		row.Evidence = &domain.EvidenceAsked{From: 1, To: 2, Identities: known}
		e.rows.rows[note.ID] = row
		require.NoError(t, e.x.Note(t.Context(), note))
		lines, _ := e.entries()
		require.Len(t, lines, 1)
		require.Equal(t, known, strings.Contains(lines[0], `"identities":true`))
		read, _ := entriesOf(t, e.w, ledger.KindAccess)
		require.Contains(t, read[0], `"what":"export"`)
		require.Equal(t, known, len(read) == 2 && strings.Contains(read[1], `"what":"identity"`))
	}
}

func TestNote_OneEntryForAnExport(t *testing.T) {
	e := newExporting(t)
	note := e.made(false)
	require.NoError(t, e.x.Note(t.Context(), note))
	lines, blocks := e.entries()
	require.Len(t, lines, 1)
	row := e.rows.rows[note.ID]
	require.Equal(t, domain.ExportReady, row.State)
	require.Equal(t, blocks[0], row.Block)
	require.True(t, strings.HasPrefix(row.By, "vp_"), row.By)
	value, err := record.Parse([]byte(lines[0]), record.MaxLine)
	require.NoError(t, err)
	text := func(v record.Value, name string) string { out, _ := v.Get(name).Text(); return out }
	require.Equal(t, []string{note.ID, device(7), exportRun, exportFile}, []string{text(value, "id"), text(value, "device_id"), text(value, "stream"),
		text(value, "file_sha384")})
	require.Equal(t, []string{"person", row.By}, []string{text(value.Get("by"), "kind"), text(value.Get("by"), "ref")})
	// Nothing in the entry says who it was.
	require.NotContains(t, lines[0], note.By.User)
	// The same block says that somebody read the run.
	reads, at := entriesOf(t, e.w, ledger.KindAccess)
	require.Len(t, reads, 1)
	require.Equal(t, blocks, at)
	require.Contains(t, reads[0], `"what":"export"`)
	require.Contains(t, reads[0], row.By)
	require.Equal(t, []string{"odin.vor.export.made"}, e.w.told.events["vor-export-"+note.ID])

	// The same command again: no second entry. The event goes out under the same id, which the queue takes once.
	require.NoError(t, e.x.Note(t.Context(), note))
	lines, _ = e.entries()
	require.Len(t, lines, 1)
	require.Len(t, e.w.told.events["vor-export-"+note.ID], 2)
}

// The block was written and nobody could say so: the table was away, or the answer of the ledger got lost. The command
// comes again, and the ledger itself says that the entry is there.
func TestNote_TheEntryIsFoundInTheLedger(t *testing.T) {
	for name, lose := range map[string]func(e *exporting){
		"the table": func(e *exporting) { e.rows.deaf = true },
		"the answer": func(e *exporting) {
			once := true
			e.c.people.lost = func() bool { lost := once; once = false; return lost }
		},
	} {
		e := newExporting(t)
		note := e.made(false)
		lose(e)
		require.Error(t, e.x.Note(t.Context(), note), name)
		require.Equal(t, domain.ExportMade, e.rows.rows[note.ID].State, name)
		require.Empty(t, e.w.told.events["vor-export-"+note.ID], name)
		require.NoError(t, e.x.Note(t.Context(), note), name)
		lines, blocks := e.entries()
		require.Len(t, lines, 1, name)
		row := e.rows.rows[note.ID]
		require.Equal(t, domain.ExportReady, row.State, name)
		require.Equal(t, blocks[0], row.Block, name)
		require.Contains(t, lines[0], row.By, name)
	}
}

func TestNote_ACopyOfTheLedgerAndAKey(t *testing.T) {
	e := newExporting(t)
	note := e.made(true)
	note.By = domain.ExportBy{Kind: "key", Key: "key_" + ids.New("key")[4:], User: "usr_" + ids.New("usr")[4:]}
	require.NoError(t, e.x.Note(t.Context(), note))
	lines, _ := e.entries()
	require.Len(t, lines, 1)
	require.NotContains(t, lines[0], "device_id")
	require.NotContains(t, lines[0], "stream")
	value, err := record.Parse([]byte(lines[0]), record.MaxLine)
	require.NoError(t, err)
	kind, _ := value.Get("by").Get("kind").Text()
	acted, _ := value.Get("by").Get("for").Text()
	require.Equal(t, "key", kind)
	// The row names the user that the key acted for.
	require.Equal(t, acted, e.rows.rows[note.ID].By)
}

func TestNote_WhatIsNotTaken(t *testing.T) {
	e := newExporting(t)
	good := e.made(false)
	change := func(of func(n *domain.ExportNote)) domain.ExportNote { n := good; of(&n); return n }
	for name, note := range map[string]domain.ExportNote{
		"another form":   change(func(n *domain.ExportNote) { n.V = 2 }),
		"no id":          change(func(n *domain.ExportNote) { n.ID = "vxp_" }),
		"unknown":        change(func(n *domain.ExportNote) { n.ID = ids.New("vxp") }),
		"another file":   change(func(n *domain.ExportNote) { n.File = strings.Replace(exportFile, "0", "1", 1) }),
		"another run":    change(func(n *domain.ExportNote) { n.Stream = "run_01JABCDEFGHJKMNPQRSTVWXYZ1" }),
		"another device": change(func(n *domain.ExportNote) { n.Device = device(8) }),
		"nobody":         change(func(n *domain.ExportNote) { n.By = domain.ExportBy{Kind: "user"} }),
	} {
		require.NoError(t, e.x.Note(t.Context(), note), name)
	}
	// An export that failed or whose files are gone gets no entry any more.
	for _, state := range []string{domain.ExportFailed, domain.ExportRemoved} {
		note := e.made(false)
		row := e.rows.rows[note.ID]
		row.State = state
		e.rows.rows[note.ID] = row
		require.NoError(t, e.x.Note(t.Context(), note), state)
	}
	lines, _ := e.entries()
	require.Empty(t, lines)
	require.Empty(t, e.w.told.events)

	// What must come again: the row is not made yet, or the table does not answer.
	early := e.made(false)
	row := e.rows.rows[early.ID]
	row.State = domain.ExportPending
	e.rows.rows[early.ID] = row
	require.Error(t, e.x.Note(t.Context(), early))
	e.rows.down = true
	require.Error(t, e.x.Note(t.Context(), good))
	e.rows.down = false
	lines, _ = e.entries()
	require.Empty(t, lines)
	require.NoError(t, e.x.Note(t.Context(), good))
	lines, _ = e.entries()
	require.Len(t, lines, 1)
}
