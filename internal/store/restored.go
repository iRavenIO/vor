package store

import (
	"context"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/vor/internal/domain"
)

// Restores are the accepted restores that the tables know (vor_restored), and the deletions and the erasures that they
// gave up (vor_deletion_again, vor_erasure_again).
type Restores struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

// Known gives the epoch of the newest restore that the tables know, and the one for which the index was emptied. Both are 0
// when there was none.
func (s *Restores) Known(ctx context.Context) (epoch, indexed int64, err error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT epoch, indexed FROM vor_restored WHERE tenant_id = ?", Args: []any{s.Tenant}})
	if err != nil || !rows.Next() {
		return 0, 0, err
	}
	return epoch, indexed, rows.Scan(&epoch, &indexed)
}

// copies are the tables that only copy what the ledger says. Each is made again from it.
var copies = []string{"vor_sender", "vor_sender_key", "vor_entered", "vor_person", "vor_person_erased", "vor_person_applied",
	"vor_class", "vor_hold", "vor_rule_applied", "vor_note", "vor_note_applied", "vor_deletion_applied", "vor_review", "vor_review_applied", "vor_erasure"}

// Begin empties every copy of the ledger, all or nothing, and keeps the deletions whose tombstone was at the block from or
// later, and the erasures that were asked for then, so that they are carried out again. An earlier tombstone still stands, but the store may have its data keys again:
// it is open until a read finds them gone. by is who accepted the restore. Where the tables know this restore already,
// nothing changes.
func (s *Restores) Begin(ctx context.Context, epoch, from int64, by string) error {
	const first = "NOT EXISTS (SELECT 1 FROM vor_restored WHERE tenant_id = ? AND epoch >= ?)"
	now := s.Clock.Now().UnixMilli()
	// A deletion of the first records alone is one of a stretch, and a later one of the same stream ends at least as much.
	stmts := []rq.Stmt{{SQL: "INSERT INTO vor_deletion_again (tenant_id, device_id, stream, last_seq, cause, said, note, by_ref, created_at, updated_at)" +
		" SELECT tenant_id, device_id, stream, last_seq, cause, said, note, ?, ?, ? FROM vor_deletion WHERE tenant_id = ? AND block >= ? AND " + first +
		" ORDER BY block, place ON CONFLICT (tenant_id, device_id, stream) DO UPDATE SET last_seq = MAX(last_seq, excluded.last_seq)," +
		" cause = excluded.cause, said = excluded.said, note = excluded.note, by_ref = excluded.by_ref, updated_at = excluded.updated_at",
		Args: []any{by, now, now, s.Tenant, from, s.Tenant, epoch}}}
	stmts = append(stmts, rq.Stmt{SQL: "INSERT INTO vor_erasure_again (ref, said, note, by_ref, tenant_id, created_at, updated_at)" +
		" SELECT ref, said, note, ?, tenant_id, ?, ? FROM vor_erasure WHERE tenant_id = ? AND block >= ? AND " + first +
		" ON CONFLICT (tenant_id, ref) DO UPDATE SET said = excluded.said, note = excluded.note, by_ref = excluded.by_ref, updated_at = excluded.updated_at",
		Args: []any{by, now, now, s.Tenant, from, s.Tenant, epoch}})
	stmts = append(stmts,
		rq.Stmt{SQL: "DELETE FROM vor_deletion WHERE tenant_id = ? AND block >= ? AND " + first, Args: []any{s.Tenant, from, s.Tenant, epoch}},
		rq.Stmt{SQL: "UPDATE vor_deletion SET removed_at = 0, updated_at = ? WHERE tenant_id = ? AND " + first, Args: []any{now, s.Tenant, s.Tenant, epoch}})
	for _, table := range copies {
		stmts = append(stmts, rq.Stmt{SQL: "DELETE FROM " + table + " WHERE tenant_id = ? AND " + first, Args: []any{s.Tenant, s.Tenant, epoch}})
	}
	stmts = append(stmts,
		rq.Stmt{SQL: "UPDATE vor_mark SET applied = 0, updated_at = ? WHERE tenant_id = ? AND " + first, Args: []any{now, s.Tenant, s.Tenant, epoch}},
		rq.Stmt{SQL: "INSERT INTO vor_restored (tenant_id, epoch, created_at, updated_at) VALUES (?, ?, ?, ?)" +
			" ON CONFLICT (tenant_id) DO UPDATE SET epoch = excluded.epoch, updated_at = excluded.updated_at WHERE excluded.epoch > epoch",
			Args: []any{s.Tenant, epoch, now, now}})
	_, err := s.DB.Exec(ctx, stmts...)
	return err
}

// Indexed notes that the index was emptied for a restore.
func (s *Restores) Indexed(ctx context.Context, epoch int64) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE vor_restored SET indexed = ?, updated_at = ? WHERE tenant_id = ? AND indexed < ?",
		Args: []any{epoch, s.Clock.Now().UnixMilli(), s.Tenant, epoch}})
	return err
}

// Again gives the deletions that are to be carried out again. By is who accepted the restore.
func (s *Restores) Again(ctx context.Context) ([]domain.Deletion, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT device_id, stream, last_seq, cause, said, note, by_ref FROM vor_deletion_again" +
		" WHERE tenant_id = ? ORDER BY device_id, stream", Args: []any{s.Tenant}})
	if err != nil {
		return nil, err
	}
	var out []domain.Deletion
	for rows.Next() {
		var d domain.Deletion
		if err := rows.Scan(&d.Device, &d.Stream, &d.Last, &d.Cause, &d.Said, &d.Note, &d.By); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, nil
}

// Withheld are the deletions that count for a reader: the tombstones of the ledger, and those that a restore gave up and that
// are not carried out again yet.
type Withheld struct {
	*Deletions
	Restores *Restores
}

// Of gives those of a stream.
func (s Withheld) Of(ctx context.Context, device, stream string) ([]domain.Deletion, error) {
	// A new tombstone is written before its row goes, so this order misses none.
	again, err := s.Restores.Again(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.Deletions.Of(ctx, device, stream)
	for _, d := range again {
		if d.Device == device && d.Stream == stream {
			d.First = 1
			out = append(out, d)
		}
	}
	return out, err
}

// Done removes one of them: its new tombstone is in the ledger.
func (s *Restores) Done(ctx context.Context, device, stream string) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "DELETE FROM vor_deletion_again WHERE tenant_id = ? AND device_id = ? AND stream = ?",
		Args: []any{s.Tenant, device, stream}})
	return err
}
