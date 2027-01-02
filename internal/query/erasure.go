package query

import (
	"net/http"
	"time"

	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ingest"
)

// oneErasure shows how the erasure of a person stands. What the ledger ended is removed once its keys and objects were seen
// to be gone, and complete once no copy of the store can have them any more.
func oneErasure(s *Service, w http.ResponseWriter, r *http.Request) error {
	if _, err := asked(r); err != nil {
		return err
	}
	is, err := ingest.ReadErasure(r.Context(), s.Chain, r.PathValue("ref"), s.Clock.Now())
	if err != nil {
		return err
	}
	out := is.Shown()
	if is.Open() {
		return httpx.JSON(w, http.StatusOK, out)
	}
	last, all, err := s.removed(r, is)
	if err != nil {
		return err
	}
	// A record that came before the erasure and had no seal can still come into the ledger for some days.
	if arrival := is.LastArrival(); !all || s.Clock.Now().Before(arrival) {
		return httpx.JSON(w, http.StatusOK, out)
	}
	complete := last.Add(time.Duration(s.CopyDays()) * 24 * time.Hour)
	out["state"], out["removed_at"], out["complete_on"] = domain.DeletionRemoved, last.UTC().Format(time.RFC3339Nano), complete.UTC().Format(time.RFC3339Nano)
	if !s.Clock.Now().Before(complete) {
		out["state"] = domain.DeletionComplete
	}
	return httpx.JSON(w, http.StatusOK, out)
}

// removed gives when the last key or object of an erased person was seen to be gone. all is false while one may be there.
func (s *Service) removed(r *http.Request, is ingest.Erasure) (last time.Time, all bool, err error) {
	later := func(at time.Time) bool {
		if at.After(last) {
			last = at
		}
		return !at.IsZero()
	}
	for _, stream := range is.Streams {
		rows, err := s.Deletions.Of(r.Context(), stream.Device, stream.Stream)
		if err != nil {
			return last, false, err
		}
		if len(rows) == 0 {
			return last, false, nil
		}
		for _, row := range rows {
			if !later(row.Removed) {
				return last, false, nil
			}
		}
	}
	for _, n := range is.Notes {
		row, found, err := s.Notes.One(r.Context(), n.ID)
		if err != nil || !found || !later(row.Removed) {
			return last, false, err
		}
	}
	at, err := s.Erased.Gone(r.Context(), is.Ref)
	return last, err == nil && later(at), err
}
