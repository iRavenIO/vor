package store

import (
	"context"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/vor/internal/domain"
)

// Rules are the rows of the retention classes and of the holds that stand.
type Rules struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

// Load gives every row and the block that the tables stand at, or 0. The block is read first and again at the end, so
// that rows of two states are never given as one.
func (s *Rules) Load(ctx context.Context) (int64, []domain.ClassChange, []domain.Hold, error) {
	for {
		before, err := s.applied(ctx)
		if err != nil {
			return 0, nil, nil, err
		}
		changes, err := s.changes(ctx)
		if err != nil {
			return 0, nil, nil, err
		}
		holds, err := s.holds(ctx)
		if err != nil {
			return 0, nil, nil, err
		}
		after, err := s.applied(ctx)
		if err != nil {
			return 0, nil, nil, err
		}
		if before == after {
			return after, changes, holds, nil
		}
	}
}

func (s *Rules) applied(ctx context.Context) (int64, error) {
	var n int64
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT applied FROM vor_rule_applied WHERE tenant_id = ?", Args: []any{s.Tenant}})
	if err != nil || !rows.Next() {
		return 0, err
	}
	return n, rows.Scan(&n)
}

func (s *Rules) changes(ctx context.Context) ([]domain.ClassChange, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT class, min_days, max_days, ground, counts_from, at, block, place FROM vor_class" +
		" WHERE tenant_id = ? ORDER BY block, place", Args: []any{s.Tenant}})
	if err != nil {
		return nil, err
	}
	var out []domain.ClassChange
	for rows.Next() {
		var c domain.ClassChange
		if err := rows.Scan(&c.Class, &c.MinDays, &c.MaxDays, &c.Ground, &c.From, &c.At, &c.Block, &c.Place); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, nil
}

func (s *Rules) holds(ctx context.Context) ([]domain.Hold, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id, scope, device_id, stream, ref, block, place FROM vor_hold WHERE tenant_id = ?" +
		" AND released_block = 0 ORDER BY id", Args: []any{s.Tenant}})
	if err != nil {
		return nil, err
	}
	var out []domain.Hold
	for rows.Next() {
		var h domain.Hold
		if err := rows.Scan(&h.ID, &h.Scope, &h.Device, &h.Stream, &h.Ref, &h.Block, &h.Place); err != nil {
			return nil, err
		}
		out = append(out, h)
	}
	return out, nil
}

// Apply writes what the blocks after from and up to n say, all or nothing. It gives false and writes nothing when the
// tables do not stand at from any more: another copy was first.
func (s *Rules) Apply(ctx context.Context, from, n int64, changes []domain.ClassChange, held []domain.Hold,
	released []domain.Release, withdrawn []domain.Withdrawn) (bool, error) {
	const still = "EXISTS (SELECT 1 FROM vor_rule_applied WHERE tenant_id = ? AND applied = ?)"
	now := s.Clock.Now().UnixMilli()
	stmts := []rq.Stmt{{SQL: "INSERT INTO vor_rule_applied (tenant_id, applied, created_at, updated_at) VALUES (?, 0, ?, ?)" +
		" ON CONFLICT DO NOTHING", Args: []any{s.Tenant, now, now}}}
	for _, c := range changes {
		stmts = append(stmts, rq.Stmt{SQL: "INSERT INTO vor_class (class, min_days, max_days, ground, counts_from, at, block, place, tenant_id," +
			" created_at, updated_at) SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ? WHERE " + still + " ON CONFLICT DO NOTHING",
			Args: []any{c.Class, c.MinDays, c.MaxDays, c.Ground, c.From, c.At, c.Block, c.Place, s.Tenant, now, now, s.Tenant, from}})
	}
	for _, w := range withdrawn {
		stmts = append(stmts, rq.Stmt{SQL: "DELETE FROM vor_class WHERE tenant_id = ? AND class = ? AND counts_from = ? AND " + still,
			Args: []any{s.Tenant, w.Class, w.From, s.Tenant, from}})
	}
	for _, h := range held {
		stmts = append(stmts, rq.Stmt{SQL: "INSERT INTO vor_hold (id, scope, device_id, stream, ref, block, place, tenant_id, created_at, updated_at)" +
			" SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ? WHERE " + still + " ON CONFLICT DO NOTHING",
			Args: []any{h.ID, h.Scope, h.Device, h.Stream, h.Ref, h.Block, h.Place, s.Tenant, now, now, s.Tenant, from}})
	}
	for _, r := range released {
		stmts = append(stmts, rq.Stmt{SQL: "UPDATE vor_hold SET released_block = ?, released_place = ?, updated_at = ? WHERE tenant_id = ? AND id = ? AND " + still,
			Args: []any{r.Block, r.Place, now, s.Tenant, r.Hold, s.Tenant, from}})
	}
	stmts = append(stmts, rq.Stmt{SQL: "UPDATE vor_rule_applied SET applied = ?, updated_at = ? WHERE tenant_id = ? AND applied = ?",
		Args: []any{n, now, s.Tenant, from}})
	done, err := s.DB.Exec(ctx, stmts...)
	return err == nil && done[len(done)-1].RowsAffected > 0, err
}

// Changes gives every change of every class, in the order of the ledger.
func (s *Rules) Changes(ctx context.Context) ([]domain.ClassChange, error) { return s.changes(ctx) }

// Holds gives the holds after an id, at most limit of them, in the order in which they were set. standing leaves out those
// that were released.
func (s *Rules) Holds(ctx context.Context, standing bool, after string, limit int) ([]domain.Hold, error) {
	where := ""
	if standing {
		where = " AND released_block = 0"
	}
	rows, err := s.DB.Query(ctx, rq.None, rq.Stmt{SQL: "SELECT id, block, place, released_block, released_place FROM vor_hold WHERE tenant_id = ?" +
		" AND id > ?" + where + " ORDER BY id LIMIT ?", Args: []any{s.Tenant, after, limit}})
	if err != nil {
		return nil, err
	}
	var out []domain.Hold
	for rows.Next() {
		var h domain.Hold
		if err := rows.Scan(&h.ID, &h.Block, &h.Place, &h.Released.Block, &h.Released.Place); err != nil {
			return nil, err
		}
		h.Released.Hold = h.ID
		out = append(out, h)
	}
	return out, nil
}

// Empty removes every row, so that the tables stand at no block.
func (s *Rules) Empty(ctx context.Context) error {
	var stmts []rq.Stmt
	for _, table := range []string{"vor_class", "vor_hold", "vor_rule_applied"} {
		stmts = append(stmts, rq.Stmt{SQL: "DELETE FROM " + table + " WHERE tenant_id = ?", Args: []any{s.Tenant}})
	}
	_, err := s.DB.Exec(ctx, stmts...)
	return err
}
