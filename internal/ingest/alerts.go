package ingest

import (
	"context"
	"slices"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/note"
)

func init() {
	errs.Register("alert_not_found", 404, "There is no such alert.")
}

// NoteAlert writes what somebody says of an alert: what the cause was and what was done. It gives the block of the entry.
func (s *Service) NoteAlert(ctx context.Context, by caller, key, words string) (int64, error) {
	if !slices.Contains(ledger.AlertKeys, key) {
		return 0, errs.New("alert_not_found")
	}
	if note.Check(words) != nil {
		return 0, httpx.Invalid("text")
	}
	return s.worded(ctx, by, words, []record.Member{text("kind", ledger.KindAlert), text("key", key)})
}
