package store

import (
	"context"
	"time"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/vor/internal/domain"
)

// Asked are the deletions that wait for a second person.
type Asked struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

// Add writes a deletion that was asked for. One that waits for the same stream stays, and then nothing is written.
func (s *Asked) Add(ctx context.Context, is domain.Asked) error {
	now := s.Clock.Now().UnixMilli()
	_, err := s.DB.Exec(ctx,
		rq.Stmt{SQL: "DELETE FROM vor_asked WHERE tenant_id = ? AND ends_at <= ?", Args: []any{s.Tenant, now}},
		rq.Stmt{SQL: "INSERT INTO vor_asked (id, sender_id, device_id, stream, sealed, at, ends_at, tenant_id, created_at, updated_at)" +
			" VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING", Args: []any{is.ID, is.Sender, is.Device, is.Stream, is.Sealed,
			is.At.UnixMilli(), is.Ends.UnixMilli(), s.Tenant, now, now}})
	return err
}

func (s *Asked) one(ctx context.Context, where string, args ...any) (domain.Asked, bool, error) {
	var out domain.Asked
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id, sender_id, device_id, stream, sealed, at, ends_at FROM vor_asked" +
		" WHERE tenant_id = ? AND ends_at > ? AND " + where, Args: append([]any{s.Tenant, s.Clock.Now().UnixMilli()}, args...)})
	if err != nil || !rows.Next() {
		return out, false, err
	}
	var at, ends int64
	err = rows.Scan(&out.ID, &out.Sender, &out.Device, &out.Stream, &out.Sealed, &at, &ends)
	out.At, out.Ends = time.UnixMilli(at).UTC(), time.UnixMilli(ends).UTC()
	return out, err == nil, err
}

// Get gives a deletion that waits, by its id.
func (s *Asked) Get(ctx context.Context, id string) (domain.Asked, bool, error) {
	return s.one(ctx, "id = ?", id)
}

// Of gives the deletion that waits for a stream.
func (s *Asked) Of(ctx context.Context, sender, stream string) (domain.Asked, bool, error) {
	return s.one(ctx, "sender_id = ? AND stream = ?", sender, stream)
}

// End removes the deletion that waits for a stream.
func (s *Asked) End(ctx context.Context, sender, stream string) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "DELETE FROM vor_asked WHERE tenant_id = ? AND sender_id = ? AND stream = ?",
		Args: []any{s.Tenant, sender, stream}})
	return err
}

// Sweep removes those that nobody confirmed in time.
func (s *Asked) Sweep(ctx context.Context) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "DELETE FROM vor_asked WHERE tenant_id = ? AND ends_at <= ?",
		Args: []any{s.Tenant, s.Clock.Now().UnixMilli()}})
	return err
}
