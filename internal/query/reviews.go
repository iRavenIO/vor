package query

import (
	"context"
	"net/http"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

// Reviews are the rows of the reviews. *store.Reviews is one.
type Reviews interface {
	List(ctx context.Context, asked domain.ReviewsAsked) ([]domain.Review, error)
	Covering(ctx context.Context, device, stream string, from, to int64) ([][2]int64, error)
}

func listReviews(s *Service, w http.ResponseWriter, r *http.Request) error {
	q, err := asked(r, "sender", "stream", "from", "to", "cursor", "limit")
	if err != nil {
		return err
	}
	page, err := httpx.ReadPage(r)
	if err != nil {
		return err
	}
	in := domain.ReviewsAsked{Stream: q["stream"], Limit: page.Limit + 1}
	sender, named := q["sender"]
	if (named && !ids.Valid(sender, "snd")) || (in.Stream != "" && !named) {
		return httpx.Invalid("sender")
	}
	if in.From, err = moment(q, "from"); err != nil {
		return err
	}
	if in.To, err = moment(q, "to"); err != nil {
		return err
	}
	if in.To > 0 && in.To < in.From {
		return httpx.Invalid("to")
	}
	var after struct {
		Block int64 `json:"block"`
		Place int   `json:"place"`
	}
	if page.Cursor != "" {
		if err := httpx.DecodeCursor(page.Cursor, &after); err != nil {
			return err
		}
	}
	in.Block, in.Place = after.Block, after.Place
	if named {
		is, found, err := s.Senders.One(r.Context(), sender)
		if err != nil {
			return away(r.Context(), "database", err)
		}
		if !found {
			return errs.New("sender_not_found")
		}
		in.Device = is.DeviceID
	}
	rows, err := s.Reviews.List(r.Context(), in)
	if err != nil {
		return away(r.Context(), "database", err)
	}
	out := map[string]any{}
	if len(rows) > page.Limit {
		rows = rows[:page.Limit]
		after.Block, after.Place = rows[len(rows)-1].Block, rows[len(rows)-1].Place
		out["next_cursor"] = httpx.EncodeCursor(after)
	}
	list := make([]map[string]any, len(rows))
	for i, is := range rows {
		if list[i], err = s.review(r.Context(), is); err != nil {
			return err
		}
	}
	out["reviews"] = list
	if in.From > 0 && in.To > 0 {
		covered, err := s.Reviews.Covering(r.Context(), in.Device, in.Stream, in.From, in.To)
		if err != nil {
			return away(r.Context(), "database", err)
		}
		gaps := []map[string]any{}
		for _, gap := range uncovered(covered, in.From, in.To) {
			gaps = append(gaps, map[string]any{"from": stamp(gap[0]), "to": stamp(gap[1])})
		}
		out["gaps"] = gaps
	}
	return httpx.JSON(w, http.StatusOK, out)
}

// uncovered gives the stretches between from and to that none of the given ones covers. They come with the earliest first.
func uncovered(covered [][2]int64, from, to int64) (out [][2]int64) {
	for _, is := range covered {
		if is[0] > from {
			out = append(out, [2]int64{from, min(is[0], to)})
		}
		if from = max(from, is[1]); from >= to {
			return out
		}
	}
	if from < to {
		out = append(out, [2]int64{from, to})
	}
	return out
}

// review shows what the signed block says of a review. Its words are read with their note.
func (s *Service) review(ctx context.Context, is domain.Review) (map[string]any, error) {
	b, err := s.Chain.Block(ctx, is.Block)
	if err != nil {
		return nil, away(ctx, "object", err)
	}
	if is.Place < 0 || is.Place >= len(b.Entries) || b.Entries[is.Place].Kind != ledger.KindReview {
		return nil, away(ctx, "database", errRow)
	}
	v := b.Entries[is.Place].Value
	out := map[string]any{"block": b.N, "at": stamp(b.At)}
	for _, name := range []string{"scope", "device_id", "stream", "result", "note"} {
		if text, ok := v.Get(name).Text(); ok {
			out[name] = text
		}
	}
	for _, name := range []string{"from", "to"} {
		at, _ := v.Get(name).Whole()
		out[name] = stamp(at)
	}
	ref, _ := v.Get("by").Get("ref").Text()
	user, acted := v.Get("by").Get("for").Text()
	out["by"] = ref
	if acted {
		out["for"] = user
	}
	if is.Sender != "" {
		out["sender"] = is.Sender
		out["own"] = is.Owner != "" && (is.Owner == ref || is.Owner == user)
	}
	return out, nil
}
