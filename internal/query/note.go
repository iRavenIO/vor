package query

import (
	"context"
	"errors"
	"net/http"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/note"
)

// Note gives the text of a note once it fits the hash that its entry in the ledger holds. The table says only which
// entry that is: the hash is that of the signed block.
func (s *Service) Note(ctx context.Context, id string) (note.Read, int64, error) {
	if !ids.Valid(id, "vnt") {
		return note.Read{}, 0, errs.New("note_not_found")
	}
	row, found, err := s.Notes.One(ctx, id)
	if err != nil {
		return note.Read{}, 0, away(ctx, "database", err)
	}
	if !found || row.EndBlock > 0 {
		return note.Read{}, 0, errs.New("note_not_found")
	}
	b, err := s.Chain.Block(ctx, row.Block)
	if err != nil {
		return note.Read{}, 0, away(ctx, "object", err)
	}
	if row.Place < 0 || row.Place >= len(b.Entries) {
		return note.Read{}, 0, errs.New("note_differs")
	}
	entry := b.Entries[row.Place].Value
	named, _ := entry.Get("note").Text()
	said, _ := entry.Get("said").Text()
	is, err := s.Texts.Read(ctx, id)
	switch {
	case errors.Is(err, note.ErrGone):
		// It may have been removed just now. Else an object is missing that the ledger says is kept.
		if row, found, err = s.Notes.One(ctx, id); err != nil {
			return note.Read{}, 0, away(ctx, "database", err)
		}
		if !found || row.EndBlock > 0 {
			return note.Read{}, 0, errs.New("note_not_found")
		}
		return note.Read{}, 0, errs.New("note_differs")
	case errors.Is(err, note.ErrDiffers), err == nil && (named != id || said == "" || is.Said != said):
		return note.Read{}, 0, errs.New("note_differs")
	case errs.Is(err, "key_service_unavailable"):
		return note.Read{}, 0, err
	case err != nil:
		return note.Read{}, 0, away(ctx, "object", err)
	}
	return is, row.Block, nil
}

func oneNote(s *Service, w http.ResponseWriter, r *http.Request) error {
	if _, err := asked(r); err != nil {
		return err
	}
	is, block, err := s.Note(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"id": is.ID, "text": is.Text, "author": is.Author, "at": stamp(is.At.UnixMicro()), "block": block})
}
