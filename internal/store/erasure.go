package store

import (
	"context"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/vor/internal/domain"
)

// Erasures are the erasures that the ledger asks for (vor_erasure), and those that a restore gave up (vor_erasure_again).
type Erasures struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

// Note writes what the ledger asks for. Of two entries for one reference the newer one stays.
func (s *Erasures) Note(ctx context.Context, asked []domain.ErasureAsked) error {
	if len(asked) == 0 {
		return nil
	}
	now := s.Clock.Now().UnixMilli()
	var stmts []rq.Stmt
	for _, e := range asked {
		stmts = append(stmts, rq.Stmt{SQL: "INSERT INTO vor_erasure (ref, block, said, note, tenant_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)" +
			" ON CONFLICT (tenant_id, ref) DO UPDATE SET block = excluded.block, said = excluded.said, note = excluded.note," +
			" updated_at = excluded.updated_at WHERE excluded.block > vor_erasure.block", Args: []any{e.Ref, e.Block, e.Said, e.Note, s.Tenant, now, now}})
	}
	_, err := s.DB.Exec(ctx, stmts...)
	return err
}

// Again gives those that a restore gave up.
func (s *Erasures) Again(ctx context.Context) ([]domain.ErasureAsked, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT ref, said, note, by_ref FROM vor_erasure_again WHERE tenant_id = ? ORDER BY ref", Args: []any{s.Tenant}})
	if err != nil {
		return nil, err
	}
	var out []domain.ErasureAsked
	for rows.Next() {
		var e domain.ErasureAsked
		if err := rows.Scan(&e.Ref, &e.Said, &e.Note, &e.By); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, nil
}

// Done removes one of them: the ledger asks for it again.
func (s *Erasures) Done(ctx context.Context, ref string) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "DELETE FROM vor_erasure_again WHERE tenant_id = ? AND ref = ?", Args: []any{s.Tenant, ref}})
	return err
}
