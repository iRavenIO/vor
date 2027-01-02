package store

import (
	"context"
	"time"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/vor/internal/domain"
)

// Deletions are the rows of the tombstones.
type Deletions struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

// Applied gives the last block that the table knows, or 0.
func (s *Deletions) Applied(ctx context.Context) (int64, error) {
	var n int64
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT applied FROM vor_deletion_applied WHERE tenant_id = ?", Args: []any{s.Tenant}})
	if err != nil || !rows.Next() {
		return 0, err
	}
	return n, rows.Scan(&n)
}

// Apply writes the tombstones of the blocks after from and up to n, all or nothing. It gives false and writes nothing
// when the table does not stand at from any more: another copy was first. A row that is there keeps its removed_at.
func (s *Deletions) Apply(ctx context.Context, from, n int64, found []domain.Deletion) (bool, error) {
	const still = "EXISTS (SELECT 1 FROM vor_deletion_applied WHERE tenant_id = ? AND applied = ?)"
	now := s.Clock.Now().UnixMilli()
	stmts := []rq.Stmt{{SQL: "INSERT INTO vor_deletion_applied (tenant_id, applied, created_at, updated_at) VALUES (?, 0, ?, ?)" +
		" ON CONFLICT DO NOTHING", Args: []any{s.Tenant, now, now}}}
	for _, d := range found {
		stmts = append(stmts, rq.Stmt{SQL: "INSERT INTO vor_deletion (id, device_id, stream, first_seq, last_seq, cause, said, note, by_ref," +
			" block, place, at, tenant_id, created_at, updated_at) SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ? WHERE " + still +
			" ON CONFLICT DO NOTHING", Args: []any{d.ID, d.Device, d.Stream, d.First, d.Last, d.Cause, d.Said, d.Note, d.By, d.Block, d.Place,
			d.At.UnixMicro(), s.Tenant, now, now, s.Tenant, from}})
	}
	stmts = append(stmts, rq.Stmt{SQL: "UPDATE vor_deletion_applied SET applied = ?, updated_at = ? WHERE tenant_id = ? AND applied = ?",
		Args: []any{n, now, s.Tenant, from}})
	done, err := s.DB.Exec(ctx, stmts...)
	return err == nil && done[len(done)-1].RowsAffected > 0, err
}

func (s *Deletions) rows(ctx context.Context, where string, args ...any) ([]domain.Deletion, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id, device_id, stream, first_seq, last_seq, cause, said, note, by_ref, block, place," +
		" at, removed_at FROM vor_deletion WHERE tenant_id = ?" + where + " ORDER BY block, place", Args: append([]any{s.Tenant}, args...)})
	if err != nil {
		return nil, err
	}
	var out []domain.Deletion
	for rows.Next() {
		var d domain.Deletion
		var at, removed int64
		if err := rows.Scan(&d.ID, &d.Device, &d.Stream, &d.First, &d.Last, &d.Cause, &d.Said, &d.Note, &d.By, &d.Block, &d.Place, &at,
			&removed); err != nil {
			return nil, err
		}
		d.At = time.UnixMicro(at).UTC()
		if removed > 0 {
			d.Removed = time.UnixMilli(removed).UTC()
		}
		out = append(out, d)
	}
	return out, nil
}

// Of gives the tombstones of a stream, the oldest first.
func (s *Deletions) Of(ctx context.Context, device, stream string) ([]domain.Deletion, error) {
	return s.rows(ctx, " AND device_id = ? AND stream = ?", device, stream)
}

// Open gives the tombstones whose data keys were not yet found gone, at most limit of them.
func (s *Deletions) Open(ctx context.Context, limit int) ([]domain.Deletion, error) {
	all, err := s.rows(ctx, " AND removed_at = 0")
	if len(all) > limit {
		all = all[:limit]
	}
	return all, err
}

// Removed notes that a read found the data keys of a tombstone gone. The first time stays.
func (s *Deletions) Removed(ctx context.Context, id string, at time.Time) error {
	now := s.Clock.Now().UnixMilli()
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE vor_deletion SET removed_at = ?, updated_at = ? WHERE tenant_id = ? AND id = ? AND removed_at = 0",
		Args: []any{at.UnixMilli(), now, s.Tenant, id}})
	return err
}
