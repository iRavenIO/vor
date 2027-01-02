package query

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/note"
)

// desk has one note: its row, and what its object says.
type desk struct {
	row  domain.Note
	text note.Read
	err  error
	down error
	// ends is a tombstone that comes between the two looks at the row.
	ends int64
}

func (d *desk) One(_ context.Context, id string) (domain.Note, bool, error) {
	row := d.row
	return row, id == row.ID, d.down
}

func (d *desk) Read(context.Context, string) (note.Read, error) {
	d.row.EndBlock = d.ends
	return d.text, d.err
}

func TestNote(t *testing.T) {
	w := newWorld(t)
	id, said := ids.New("vnt"), record.HashOf([]byte("said")).String()
	entry, err := ledger.NewEntry(record.ObjectValue(field("kind", ledger.KindSender), field("note", id), field("said", said)))
	require.NoError(t, err)
	n := int64(len(w.h.blocks) + 1)
	w.h.blocks = append(w.h.blocks, &ledger.Block{Header: ledger.Header{N: n}, Entries: []ledger.Entry{entry}})
	good := desk{row: domain.Note{ID: id, Block: n}, text: note.Read{Note: note.Note{ID: id, Said: said}, Author: "vp_one", Text: "She left.", At: time.UnixMicro(at)}}
	d := good
	w.service.Notes, w.service.Texts = &d, &d
	path := "/vor/v1/notes/" + id

	status, answer, _ := w.get(w.admin, path)
	require.Equal(t, 200, status)
	require.Equal(t, map[string]any{"id": id, "text": "She left.", "author": "vp_one", "at": stamp(at), "block": float64(n)}, answer)
	status, _, code := w.get(w.reader, path)
	require.Equal(t, [2]any{403, "forbidden"}, [2]any{status, code}, "a reader sees no content")
	for _, other := range []string{"vnt_x", ids.New("vnt")} {
		status, _, code = w.get(w.admin, "/vor/v1/notes/"+other)
		require.Equal(t, [2]any{404, "note_not_found"}, [2]any{status, code})
	}
	for name, c := range map[string]struct {
		change func()
		status int
		code   string
	}{
		"another text":           {func() { d.text.Said = record.HashOf([]byte("other")).String() }, 409, "note_differs"},
		"an object that is none": {func() { d.err = note.ErrDiffers }, 409, "note_differs"},
		"no object":              {func() { d.err = note.ErrGone }, 409, "note_differs"},
		"removed just now":       {func() { d.err, d.ends = note.ErrGone, n+1 }, 404, "note_not_found"},
		"removed":                {func() { d.row.EndBlock = n + 1 }, 404, "note_not_found"},
		"a row of another entry": {func() { d.row.Block = 1 }, 409, "note_differs"},
		"a row of no entry":      {func() { d.row.Place = 7 }, 409, "note_differs"},
		"no key service":         {func() { d.err = errs.New("key_service_unavailable") }, 503, "key_service_unavailable"},
		"no store":               {func() { d.err = errAway }, 503, "store_unavailable"},
		"no database":            {func() { d.down = errAway }, 503, "store_unavailable"},
	} {
		d = good
		c.change()
		status, answer, code = w.get(w.admin, path)
		require.Equal(t, [2]any{c.status, c.code}, [2]any{status, code}, name)
		require.NotContains(t, answer, "text", name)
	}
}
