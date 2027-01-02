package store

import (
	"context"
	"strings"
	"time"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/vor/internal/domain"
)

// Notes are the rows of the notes.
type Notes struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

// Applied gives the last block that the table knows, or 0.
func (s *Notes) Applied(ctx context.Context) (int64, error) {
	var n int64
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT applied FROM vor_note_applied WHERE tenant_id = ?", Args: []any{s.Tenant}})
	if err != nil || !rows.Next() {
		return 0, err
	}
	return n, rows.Scan(&n)
}

// Apply writes what the blocks after from and up to n say of notes, in their order, all or nothing. An item with a Block
// names a note, and one with an EndBlock ends it. It gives false and writes nothing when the table does not stand at from
// any more: another copy was first. A row that is there keeps its removed_at.
func (s *Notes) Apply(ctx context.Context, from, n int64, found []domain.Note) (bool, error) {
	const still = "EXISTS (SELECT 1 FROM vor_note_applied WHERE tenant_id = ? AND applied = ?)"
	now := s.Clock.Now().UnixMilli()
	stmts := []rq.Stmt{{SQL: "INSERT INTO vor_note_applied (tenant_id, applied, created_at, updated_at) VALUES (?, 0, ?, ?)" +
		" ON CONFLICT DO NOTHING", Args: []any{s.Tenant, now, now}}}
	for _, is := range found {
		if is.Block > 0 {
			stmts = append(stmts, rq.Stmt{SQL: "INSERT INTO vor_note (id, block, place, at, tenant_id, created_at, updated_at)" +
				" SELECT ?, ?, ?, ?, ?, ?, ? WHERE " + still + " ON CONFLICT DO NOTHING",
				Args: []any{is.ID, is.Block, is.Place, is.At.UnixMicro(), s.Tenant, now, now, s.Tenant, from}})
		}
		if is.EndBlock > 0 {
			stmts = append(stmts, rq.Stmt{SQL: "UPDATE vor_note SET end_block = ?, ended_at = ?, updated_at = ? WHERE tenant_id = ? AND id = ?" +
				" AND end_block = 0 AND " + still, Args: []any{is.EndBlock, is.Ended.UnixMicro(), now, s.Tenant, is.ID, s.Tenant, from}})
		}
	}
	stmts = append(stmts, rq.Stmt{SQL: "UPDATE vor_note_applied SET applied = ?, updated_at = ? WHERE tenant_id = ? AND applied = ?",
		Args: []any{n, now, s.Tenant, from}})
	done, err := s.DB.Exec(ctx, stmts...)
	return err == nil && done[len(done)-1].RowsAffected > 0, err
}

func (s *Notes) rows(ctx context.Context, where string, args ...any) ([]domain.Note, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id, block, place, at, end_block, ended_at, removed_at FROM vor_note WHERE tenant_id = ?" +
		where, Args: append([]any{s.Tenant}, args...)})
	if err != nil {
		return nil, err
	}
	var out []domain.Note
	for rows.Next() {
		var is domain.Note
		var at, ended, removed int64
		if err := rows.Scan(&is.ID, &is.Block, &is.Place, &at, &is.EndBlock, &ended, &removed); err != nil {
			return nil, err
		}
		is.At = time.UnixMicro(at).UTC()
		if ended > 0 {
			is.Ended = time.UnixMicro(ended).UTC()
		}
		if removed > 0 {
			is.Removed = time.UnixMilli(removed).UTC()
		}
		out = append(out, is)
	}
	return out, nil
}

// One gives a note that an entry names.
func (s *Notes) One(ctx context.Context, id string) (domain.Note, bool, error) {
	all, err := s.rows(ctx, " AND id = ?", id)
	if err != nil || len(all) == 0 {
		return domain.Note{}, false, err
	}
	return all[0], true, nil
}

// Open gives ended notes whose object was not yet found gone, at most limit of them.
func (s *Notes) Open(ctx context.Context, limit int) ([]domain.Note, error) {
	return s.rows(ctx, " AND end_block > 0 AND removed_at = 0 ORDER BY end_block, id LIMIT ?", limit)
}

// Old gives notes that stand and that an entry named before a time, the oldest first, at most limit of them.
func (s *Notes) Old(ctx context.Context, before time.Time, limit int) ([]domain.Note, error) {
	return s.rows(ctx, " AND end_block = 0 AND at < ? ORDER BY at, id LIMIT ?", before.UnixMicro(), limit)
}

// Standing gives those of the notes that an entry names and no tombstone ends.
func (s *Notes) Standing(ctx context.Context, ids []string) (map[string]bool, error) {
	out := map[string]bool{}
	if len(ids) == 0 {
		return out, nil
	}
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	all, err := s.rows(ctx, " AND end_block = 0 AND id IN (?"+strings.Repeat(", ?", len(ids)-1)+")", args...)
	for _, is := range all {
		out[is.ID] = true
	}
	return out, err
}

// Removed notes that a read found the object of an ended note gone. The first time stays.
func (s *Notes) Removed(ctx context.Context, id string, at time.Time) error {
	now := s.Clock.Now().UnixMilli()
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE vor_note SET removed_at = ?, updated_at = ? WHERE tenant_id = ? AND id = ? AND end_block > 0" +
		" AND removed_at = 0", Args: []any{at.UnixMilli(), now, s.Tenant, id}})
	return err
}

// Empty removes every row, so that the table is made again from the ledger.
func (s *Notes) Empty(ctx context.Context) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "DELETE FROM vor_note WHERE tenant_id = ?", Args: []any{s.Tenant}},
		rq.Stmt{SQL: "DELETE FROM vor_note_applied WHERE tenant_id = ?", Args: []any{s.Tenant}})
	return err
}
