package store

import (
	"context"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/vor/internal/domain"
)

// Marks is the one row of vor_mark.
type Marks struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

// Mark gives the mark, or false when there is none.
func (s *Marks) Mark(ctx context.Context) (domain.Mark, bool, error) {
	var m domain.Mark
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT epoch, n, hash FROM vor_mark WHERE tenant_id = ?", Args: []any{s.Tenant}})
	if err != nil || !rows.Next() {
		return m, false, err
	}
	return m, true, rows.Scan(&m.Epoch, &m.N, &m.Hash)
}

// SetMark moves the mark forward. A copy that knows less than another changes nothing.
func (s *Marks) SetMark(ctx context.Context, m domain.Mark) error {
	now := s.Clock.Now().UnixMilli()
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "INSERT INTO vor_mark (tenant_id, epoch, n, hash, applied, created_at, updated_at)" +
		" VALUES (?, ?, ?, ?, 0, ?, ?) ON CONFLICT (tenant_id) DO UPDATE SET epoch = excluded.epoch, n = excluded.n," +
		" hash = excluded.hash, updated_at = excluded.updated_at WHERE excluded.epoch > vor_mark.epoch" +
		" OR (excluded.epoch = vor_mark.epoch AND excluded.n > vor_mark.n)",
		Args: []any{s.Tenant, m.Epoch, m.N, m.Hash, now, now}})
	return err
}

// Later gives the blocks that Vör signed and that the object store was found to lack.
func (s *Marks) Later(ctx context.Context) ([]domain.Mark, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT epoch, n, hash FROM vor_later_head WHERE tenant_id = ? ORDER BY epoch, n, hash",
		Args: []any{s.Tenant}})
	if err != nil {
		return nil, err
	}
	var out []domain.Mark
	for rows.Next() {
		var m domain.Mark
		if err := rows.Scan(&m.Epoch, &m.N, &m.Hash); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, nil
}

// AddLater notes one of them. One that is there stays.
func (s *Marks) AddLater(ctx context.Context, m domain.Mark) error {
	now := s.Clock.Now().UnixMilli()
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "INSERT INTO vor_later_head (tenant_id, epoch, n, hash, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)" +
		" ON CONFLICT DO NOTHING", Args: []any{s.Tenant, m.Epoch, m.N, m.Hash, now, now}})
	return err
}
