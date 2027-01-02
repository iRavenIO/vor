package query

import (
	"context"
	"errors"
	"net/http"

	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

// Holds are the rows of the holds. *store.Rules is one.
type Holds interface {
	Holds(ctx context.Context, standing bool, after string, limit int) ([]domain.Hold, error)
}

var errRow = errors.New("query: a row of a hold is not what the ledger says")

// said gives the entry that a row names. The rows say only where the entries lie: what is shown comes from the signed block.
func (s *Service) said(ctx context.Context, n int64, place int, kind, member, id string) (*ledger.Block, ledger.Entry, error) {
	b, err := s.Chain.Block(ctx, n)
	if err != nil {
		return nil, ledger.Entry{}, away(ctx, "object", err)
	}
	if place >= 0 && place < len(b.Entries) {
		e := b.Entries[place]
		if is, _ := e.Value.Get(member).Text(); e.Kind == kind && is == id {
			return b, e, nil
		}
	}
	return nil, ledger.Entry{}, away(ctx, "database", errRow)
}

func (s *Service) hold(ctx context.Context, h domain.Hold) (map[string]any, error) {
	b, e, err := s.said(ctx, h.Block, h.Place, ledger.KindHold, "id", h.ID)
	if err != nil {
		return nil, err
	}
	out := map[string]any{"id": h.ID, "state": domain.HoldStands, "block": b.N, "at": stamp(b.At)}
	show := func(e ledger.Entry, names map[string]string) {
		for member, name := range names {
			if is, ok := e.Value.Get(member).Text(); ok {
				out[name] = is
			}
		}
		if ref, ok := e.Value.Get("by").Get("ref").Text(); ok {
			out[names["by"]] = ref
		}
	}
	show(e, map[string]string{"scope": "scope", "device_id": "device_id", "stream": "stream", "ref": "ref", "note": "note", "by": "by"})
	if h.Released.Block > 0 {
		b, e, err := s.said(ctx, h.Released.Block, h.Released.Place, ledger.KindRelease, "hold", h.ID)
		if err != nil {
			return nil, err
		}
		out["state"], out["released_block"], out["released_at"] = domain.HoldReleased, b.N, stamp(b.At)
		show(e, map[string]string{"note": "released_note", "by": "released_by"})
	}
	return out, nil
}

func listHolds(s *Service, w http.ResponseWriter, r *http.Request) error {
	q, err := asked(r, "state", "cursor", "limit")
	if err != nil {
		return err
	}
	page, err := httpx.ReadPage(r)
	if err != nil {
		return err
	}
	if state, ok := q["state"]; ok && state != domain.HoldStands {
		return httpx.Invalid("state")
	}
	var after struct {
		ID string `json:"id"`
	}
	if page.Cursor != "" {
		if err := httpx.DecodeCursor(page.Cursor, &after); err != nil {
			return err
		}
	}
	rows, err := s.Holds.Holds(r.Context(), q["state"] != "", after.ID, page.Limit+1)
	if err != nil {
		return away(r.Context(), "database", err)
	}
	out := map[string]any{}
	if len(rows) > page.Limit {
		rows = rows[:page.Limit]
		after.ID = rows[len(rows)-1].ID
		out["next_cursor"] = httpx.EncodeCursor(after)
	}
	list := make([]map[string]any, len(rows))
	for i, h := range rows {
		if list[i], err = s.hold(r.Context(), h); err != nil {
			return err
		}
	}
	out["holds"] = list
	return httpx.JSON(w, http.StatusOK, out)
}
