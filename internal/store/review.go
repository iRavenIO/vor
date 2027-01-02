package store

import (
	"context"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/vor/internal/domain"
)

// Reviews are the rows of the reviews.
type Reviews struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

// Applied gives the last block that the table knows with its hash, or 0.
func (s *Reviews) Applied(ctx context.Context) (n int64, hash string, err error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT applied, applied_hash FROM vor_review_applied WHERE tenant_id = ?", Args: []any{s.Tenant}})
	if err != nil || !rows.Next() {
		return 0, "", err
	}
	return n, hash, rows.Scan(&n, &hash)
}

// Apply writes the reviews of the blocks after from and up to n, all or nothing. hash is that of block n. It gives false and
// writes nothing when the table does not stand at from any more: another copy was first.
func (s *Reviews) Apply(ctx context.Context, from, n int64, hash string, found []domain.Review) (bool, error) {
	now := s.Clock.Now().UnixMilli()
	stmts := []rq.Stmt{{SQL: "INSERT INTO vor_review_applied (tenant_id, applied, applied_hash, created_at, updated_at) VALUES (?, 0, '', ?, ?)" +
		" ON CONFLICT DO NOTHING", Args: []any{s.Tenant, now, now}}}
	for _, is := range found {
		stmts = append(stmts, rq.Stmt{SQL: "INSERT INTO vor_review (block, place, scope, device_id, stream, from_at, to_at, tenant_id, created_at, updated_at)" +
			" SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ? WHERE EXISTS (SELECT 1 FROM vor_review_applied WHERE tenant_id = ? AND applied = ?) ON CONFLICT DO NOTHING",
			Args: []any{is.Block, is.Place, is.Scope, is.Device, is.Stream, is.From, is.To, s.Tenant, now, now, s.Tenant, from}})
	}
	stmts = append(stmts, rq.Stmt{SQL: "UPDATE vor_review_applied SET applied = ?, applied_hash = ?, updated_at = ? WHERE tenant_id = ? AND applied = ?",
		Args: []any{n, hash, now, s.Tenant, from}})
	done, err := s.DB.Exec(ctx, stmts...)
	return err == nil && done[len(done)-1].RowsAffected > 0, err
}

// Newest gives the latest time that a review of everything reaches to, or 0.
func (s *Reviews) Newest(ctx context.Context) (to int64, err error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT COALESCE(MAX(to_at), 0) FROM vor_review WHERE tenant_id = ? AND scope = ?",
		Args: []any{s.Tenant, domain.ReviewTenant}})
	if err != nil || !rows.Next() {
		return 0, err
	}
	return to, rows.Scan(&to)
}

// during leaves the rows that cover some time between from and to. 0 is no limit.
const during = " AND (? = 0 OR r.to_at > ?) AND (? = 0 OR r.from_at < ?)"

// List gives the reviews that cover something of what is asked, in the order of the ledger. A review of everything covers
// each sender, and one of a sender each of its streams.
func (s *Reviews) List(ctx context.Context, asked domain.ReviewsAsked) ([]domain.Review, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT r.block, r.place, r.scope, r.device_id, r.stream, r.from_at, r.to_at," +
		" COALESCE(s.id, ''), COALESCE(s.owner_ref, '') FROM vor_review r LEFT JOIN vor_sender s ON s.tenant_id = r.tenant_id AND s.device_id = r.device_id" +
		" WHERE r.tenant_id = ? AND (? = '' OR r.device_id IN ('', ?)) AND (? = '' OR r.stream IN ('', ?))" + during +
		" AND (r.block > ? OR (r.block = ? AND r.place > ?)) ORDER BY r.block, r.place LIMIT ?",
		Args: []any{s.Tenant, asked.Device, asked.Device, asked.Stream, asked.Stream, asked.From, asked.From, asked.To, asked.To,
			asked.Block, asked.Block, asked.Place, asked.Limit}})
	if err != nil {
		return nil, err
	}
	var out []domain.Review
	for rows.Next() {
		var is domain.Review
		if err := rows.Scan(&is.Block, &is.Place, &is.Scope, &is.Device, &is.Stream, &is.From, &is.To, &is.Sender, &is.Owner); err != nil {
			return nil, err
		}
		out = append(out, is)
	}
	return out, nil
}

// Covering gives the times of the reviews that cover the whole of a stream, of a sender, or of everything, the earliest first.
func (s *Reviews) Covering(ctx context.Context, device, stream string, from, to int64) ([][2]int64, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT r.from_at, r.to_at FROM vor_review r WHERE r.tenant_id = ?" +
		" AND r.device_id IN ('', ?) AND r.stream IN ('', ?)" + during + " ORDER BY r.from_at",
		Args: []any{s.Tenant, device, stream, from, from, to, to}})
	if err != nil {
		return nil, err
	}
	var out [][2]int64
	for rows.Next() {
		var is [2]int64
		if err := rows.Scan(&is[0], &is[1]); err != nil {
			return nil, err
		}
		out = append(out, is)
	}
	return out, nil
}

// Empty removes every row, so that the table is made again from the ledger.
func (s *Reviews) Empty(ctx context.Context) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "DELETE FROM vor_review WHERE tenant_id = ?", Args: []any{s.Tenant}},
		rq.Stmt{SQL: "DELETE FROM vor_review_applied WHERE tenant_id = ?", Args: []any{s.Tenant}})
	return err
}
