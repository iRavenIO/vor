package query

import (
	"context"
	"maps"
	"net/http"
	"slices"

	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

// Classes are the rows of the retention classes. *store.Rules is one.
type Classes interface {
	Changes(ctx context.Context) ([]domain.ClassChange, error)
}

// change gives what the signed entry of a row says of its class.
func (s *Service) change(ctx context.Context, c domain.ClassChange) (domain.ClassChange, map[string]any, error) {
	b, e, err := s.said(ctx, c.Block, c.Place, ledger.KindRetention, "class", c.Class)
	if err != nil {
		return c, nil, err
	}
	whole := func(name string) int64 { n, _ := e.Value.Get(name).Whole(); return n }
	ground, _ := e.Value.Get("ground").Text()
	is := domain.ClassChange{Class: c.Class, From: whole("from"), At: b.At, MinDays: whole("min_days"), MaxDays: whole("max_days"), Ground: ground,
		Block: c.Block, Place: c.Place}
	out := map[string]any{"min_days": is.MinDays, "ground": ground, "from": stamp(is.Counts()), "block": b.N}
	if is.MaxDays != 0 {
		out["max_days"] = is.MaxDays
	}
	for member, name := range map[string]string{"by": "by", "second": "confirmed_by"} {
		if ref, ok := e.Value.Get(member).Get("ref").Text(); ok {
			out[name] = ref
		}
	}
	return is, out, nil
}

func listClasses(s *Service, w http.ResponseWriter, r *http.Request) error {
	if _, err := asked(r); err != nil {
		return err
	}
	rows, err := s.Classes.Changes(r.Context())
	if err != nil {
		return away(r.Context(), "database", err)
	}
	now := s.Clock.Now().UnixMicro()
	classes := map[string][]domain.ClassChange{}
	shown := map[string]map[string]any{domain.DefaultClass: {"min_days": 0}}
	for _, row := range rows {
		is, out, err := s.change(r.Context(), row)
		if err != nil {
			return err
		}
		classes[is.Class] = append(classes[is.Class], is)
		if shown[is.Class] == nil {
			shown[is.Class] = map[string]any{}
		}
		if is.Counts() > now {
			shown[is.Class]["pending"] = out
		} else {
			shown[is.Class] = out
		}
	}
	shown[domain.ActsClass] = map[string]any{"min_days": domain.ActsFloor(classes, now), "built_in": true}
	list := []map[string]any{}
	for _, name := range slices.Sorted(maps.Keys(shown)) {
		shown[name]["class"] = name
		list = append(list, shown[name])
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"classes": list})
}
