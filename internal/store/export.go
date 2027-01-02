package store

import (
	"context"
	"encoding/json"
	"slices"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/vor/internal/domain"
)

// Exports are the rows of vor_export.
type Exports struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

// asked is what the column asked holds.
type asked struct {
	Sender string `json:"sender,omitempty"`
	Device string `json:"device_id,omitempty"`
	Stream string `json:"stream,omitempty"`
	Ledger bool   `json:"ledger,omitempty"`

	Evidence *domain.EvidenceAsked `json:"evidence,omitempty"`
}

const exportColumns = "id, state, by_ref, asked, files, head, block, created_at, updated_at"

func exportOf(rows *rq.Rows) (domain.Export, error) {
	var out domain.Export
	var what, files string
	if err := rows.Scan(&out.ID, &out.State, &out.By, &what, &files, &out.Head, &out.Block, &out.Asked, &out.Changed); err != nil {
		return out, err
	}
	var a asked
	if err := json.Unmarshal([]byte(what), &a); err != nil {
		return out, err
	}
	out.Sender, out.Device, out.Stream, out.Evidence = a.Sender, a.Device, a.Stream, a.Evidence
	return out, json.Unmarshal([]byte(files), &out.Files)
}

// Add writes a new export, in the state pending.
func (s *Exports) Add(ctx context.Context, e domain.Export) error {
	what, err := json.Marshal(asked{Sender: e.Sender, Device: e.Device, Stream: e.Stream, Ledger: e.Device == "" && e.Evidence == nil, Evidence: e.Evidence})
	if err != nil {
		return err
	}
	now := s.Clock.Now().UnixMilli()
	_, err = s.DB.Exec(ctx, rq.Stmt{SQL: "INSERT INTO vor_export (id, state, by_ref, asked, files, head, block, tenant_id, created_at, updated_at)" +
		" VALUES (?, ?, '', ?, '[]', 0, 0, ?, ?, ?)", Args: []any{e.ID, domain.ExportPending, string(what), s.Tenant, now, now}})
	return err
}

// One gives an export, or false when there is none.
func (s *Exports) One(ctx context.Context, id string) (domain.Export, bool, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT " + exportColumns + " FROM vor_export WHERE tenant_id = ? AND id = ?",
		Args: []any{s.Tenant, id}})
	if err != nil || !rows.Next() {
		return domain.Export{}, false, err
	}
	out, err := exportOf(rows)
	return out, err == nil, err
}

// Made says that the files of a pending export are there, and which block was the newest then.
func (s *Exports) Made(ctx context.Context, id string, files []domain.ExportFile, head int64) error {
	list, err := json.Marshal(files)
	if err != nil {
		return err
	}
	_, err = s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE vor_export SET state = ?, files = ?, head = ?, updated_at = ? WHERE tenant_id = ? AND id = ? AND state = ?",
		Args: []any{domain.ExportMade, string(list), head, s.Clock.Now().UnixMilli(), s.Tenant, id, domain.ExportPending}})
	return err
}

// Entered says that the ledger has the entry of an export that was made: in which block, and by whom.
func (s *Exports) Entered(ctx context.Context, id, by string, block int64) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE vor_export SET state = ?, by_ref = ?, block = ?, updated_at = ? WHERE tenant_id = ? AND id = ? AND state = ?",
		Args: []any{domain.ExportReady, by, block, s.Clock.Now().UnixMilli(), s.Tenant, id, domain.ExportMade}})
	return err
}

// Failed says that an export did not come to its end: its files could not be made, or the ledger never said that it
// was made. An export that is ready stays ready.
func (s *Exports) Failed(ctx context.Context, id string) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE vor_export SET state = ?, updated_at = ? WHERE tenant_id = ? AND id = ? AND state IN (?, ?)",
		Args: []any{domain.ExportFailed, s.Clock.Now().UnixMilli(), s.Tenant, id, domain.ExportPending, domain.ExportMade}})
	return err
}

// Removed says that the files of an export are gone.
func (s *Exports) Removed(ctx context.Context, id string) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE vor_export SET state = ?, updated_at = ? WHERE tenant_id = ? AND id = ?",
		Args: []any{domain.ExportRemoved, s.Clock.Now().UnixMilli(), s.Tenant, id}})
	return err
}

// Before gives the exports in one of two states that were asked for before a time in milliseconds, the oldest first, at
// most limit.
func (s *Exports) Before(ctx context.Context, asked int64, limit int, state, or string) ([]domain.Export, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT " + exportColumns + " FROM vor_export WHERE tenant_id = ? AND state IN (?, ?)" +
		" AND created_at < ? ORDER BY created_at, id LIMIT ?", Args: []any{s.Tenant, state, or, asked, limit}})
	if err != nil {
		return nil, err
	}
	var out []domain.Export
	for rows.Next() {
		e, err := exportOf(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, nil
}

// OfStream gives the exports of one stream whose files are there or are being made, the oldest first.
func (s *Exports) OfStream(ctx context.Context, device, stream string) ([]domain.Export, error) {
	return s.standing(ctx, func(e domain.Export) bool {
		sample := func(is domain.Sample) bool { return is.Stream == stream }
		return (e.Device == device && e.Stream == stream) || (e.Evidence != nil && slices.ContainsFunc(e.Evidence.Samples, sample))
	})
}

// Naming gives the evidence packages that say who people are.
func (s *Exports) Naming(ctx context.Context) ([]domain.Export, error) {
	return s.standing(ctx, func(e domain.Export) bool { return e.Evidence != nil && e.Evidence.Identities })
}

// standing gives the exports whose files are there and that wanted says yes to.
func (s *Exports) standing(ctx context.Context, wanted func(e domain.Export) bool) ([]domain.Export, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT " + exportColumns + " FROM vor_export WHERE tenant_id = ? AND state IN (?, ?)" +
		" ORDER BY created_at, id", Args: []any{s.Tenant, domain.ExportReady, domain.ExportMade}})
	if err != nil {
		return nil, err
	}
	var out []domain.Export
	for rows.Next() {
		e, err := exportOf(rows)
		if err != nil {
			return nil, err
		}
		if wanted(e) {
			out = append(out, e)
		}
	}
	return out, nil
}
