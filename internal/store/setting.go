package store

import (
	"context"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/vor/internal/domain"
)

// Settings are the rows of vor_setting_entered.
type Settings struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

// Entered gives, for each setting that has an entry, the value of the newest one and its block.
func (s *Settings) Entered(ctx context.Context) (map[string]domain.Entered, error) {
	rows, err := s.DB.Query(ctx, rq.Strong, rq.Stmt{SQL: "SELECT setting, value, block FROM vor_setting_entered WHERE tenant_id = ?", Args: []any{s.Tenant}})
	if err != nil {
		return nil, err
	}
	out := map[string]domain.Entered{}
	for rows.Next() {
		var name string
		var e domain.Entered
		if err := rows.Scan(&name, &e.Value, &e.Block); err != nil {
			return nil, err
		}
		out[name] = e
	}
	return out, nil
}

// Enter notes the value that an entry of a block gave a setting. An entry of an older block changes nothing.
func (s *Settings) Enter(ctx context.Context, name string, e domain.Entered) error {
	now := s.Clock.Now().UnixMilli()
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "INSERT INTO vor_setting_entered (setting, value, block, tenant_id, created_at, updated_at)" +
		" VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (tenant_id, setting) DO UPDATE SET value = excluded.value, block = excluded.block," +
		" updated_at = excluded.updated_at WHERE excluded.block > vor_setting_entered.block",
		Args: []any{name, e.Value, e.Block, s.Tenant, now, now}})
	return err
}
