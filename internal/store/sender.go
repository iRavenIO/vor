package store

import (
	"context"
	"encoding/base64"
	"errors"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/vor/internal/domain"
)

// Senders are the tables of the senders: a copy of what the ledger says up to the block in vor_mark.applied, and the
// labels, which are in no ledger.
type Senders struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

// All gives every sender by id, the keys by their first block and algorithm, and the last block that the tables know. The three are of one
// moment: they are read with one statement.
func (s *Senders) All(ctx context.Context) ([]domain.Sender, int64, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT m.applied, COALESCE(s.id, ''), COALESCE(s.device_id, ''), COALESCE(s.owner_ref, '')," +
		" COALESCE(s.sort, ''), COALESCE(s.state, ''), COALESCE(s.class, ''), COALESCE(s.previous, ''), COALESCE(s.enrolled_block, 0)," +
		" COALESCE(s.next_class, ''), COALESCE(s.next_from, 0)," +
		" COALESCE(k.alg, ''), COALESCE(k.key_id, ''), COALESCE(k.public_key, ''), COALESCE(k.from_block, 0), COALESCE(k.until_block, 0)" +
		" FROM (SELECT ? AS tenant_id, COALESCE((SELECT applied FROM vor_mark WHERE tenant_id = ?), 0) AS applied) m" +
		" LEFT JOIN vor_sender s ON s.tenant_id = m.tenant_id" +
		" LEFT JOIN vor_sender_key k ON k.tenant_id = s.tenant_id AND k.sender_id = s.id" +
		" ORDER BY s.id, k.from_block, k.alg, k.key_id", Args: []any{s.Tenant, s.Tenant}})
	if err != nil {
		return nil, 0, err
	}
	var out []domain.Sender
	var applied int64
	for rows.Next() {
		var is domain.Sender
		var k domain.SenderKey
		var public string
		if err := rows.Scan(&applied, &is.ID, &is.DeviceID, &is.Owner, &is.Sort, &is.State, &is.Class, &is.Previous, &is.Block,
			&is.Next, &is.NextFrom, &k.Alg, &k.ID, &public, &k.From, &k.Until); err != nil {
			return nil, 0, err
		}
		if is.ID == "" {
			continue
		}
		if len(out) == 0 || out[len(out)-1].ID != is.ID {
			out = append(out, is)
		}
		if k.ID != "" {
			// What cannot be read is no key, and the caller sees that.
			k.Public, _ = base64.StdEncoding.DecodeString(public)
			take(&out[len(out)-1], k)
		}
	}
	return out, applied, nil
}

// take gives a sender a key: to the ones that count now, or to those before.
func take(is *domain.Sender, k domain.SenderKey) {
	if k.Until == 0 {
		is.Keys = append(is.Keys, k)
	} else {
		is.Past = append(is.Past, k)
	}
}

const appliedIs = "EXISTS (SELECT 1 FROM vor_mark WHERE tenant_id = ? AND applied = ?)"

// Apply writes the senders that the blocks after from and up to n changed, all or nothing. It gives false and writes
// nothing when the tables no longer stand at from.
func (s *Senders) Apply(ctx context.Context, from, n int64, changed []domain.Sender) (bool, error) {
	return s.write(ctx, from, n, changed, nil)
}

// Replace writes every sender and removes each row that is not of one, if the tables stand at from. The labels stay.
func (s *Senders) Replace(ctx context.Context, from, n int64, all []domain.Sender) (bool, error) {
	var first []rq.Stmt
	for _, table := range []string{"vor_sender_key", "vor_sender"} {
		first = append(first, rq.Stmt{SQL: "DELETE FROM " + table + " WHERE tenant_id = ? AND " + appliedIs, Args: []any{s.Tenant, s.Tenant, from}})
	}
	return s.write(ctx, from, n, all, first)
}

func (s *Senders) write(ctx context.Context, from, n int64, list []domain.Sender, stmts []rq.Stmt) (bool, error) {
	if n < from {
		return false, errors.New("store: the tables know more than what is written")
	}
	now := s.Clock.Now().UnixMilli()
	for _, is := range list {
		stmts = append(stmts, rq.Stmt{SQL: "INSERT INTO vor_sender (id, device_id, owner_ref, sort, class, state, previous, enrolled_block," +
			" next_class, next_from, tenant_id, created_at, updated_at) SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ? WHERE " + appliedIs +
			" ON CONFLICT (tenant_id, id) DO UPDATE SET device_id = excluded.device_id, owner_ref = excluded.owner_ref, sort = excluded.sort," +
			" class = excluded.class, state = excluded.state, previous = excluded.previous, enrolled_block = excluded.enrolled_block," +
			" next_class = excluded.next_class, next_from = excluded.next_from," +
			" updated_at = excluded.updated_at",
			Args: []any{is.ID, is.DeviceID, is.Owner, is.Sort, is.Class, is.State, is.Previous, is.Block, is.Next, is.NextFrom, s.Tenant, now, now, s.Tenant, from}})
		for _, k := range is.AllKeys() {
			stmts = append(stmts, rq.Stmt{SQL: "INSERT INTO vor_sender_key (sender_id, key_id, alg, public_key, from_block, until_block, tenant_id, created_at," +
				" updated_at) SELECT ?, ?, ?, ?, ?, ?, ?, ?, ? WHERE " + appliedIs + " ON CONFLICT (tenant_id, sender_id, key_id) DO UPDATE SET" +
				" alg = excluded.alg, public_key = excluded.public_key, from_block = excluded.from_block, until_block = excluded.until_block, updated_at = excluded.updated_at",
				Args: []any{is.ID, k.ID, k.Alg, base64.StdEncoding.EncodeToString(k.Public), k.From, k.Until, s.Tenant, now, now, s.Tenant, from}})
		}
	}
	stmts = append(stmts, rq.Stmt{SQL: "UPDATE vor_mark SET applied = ?, updated_at = ? WHERE tenant_id = ? AND applied = ?",
		Args: []any{n, now, s.Tenant, from}})
	done, err := s.DB.Exec(ctx, stmts...)
	return err == nil && done[len(done)-1].RowsAffected > 0, err
}

// Label keeps the label of a sender that has none yet.
func (s *Senders) Label(ctx context.Context, id, label string) error {
	now := s.Clock.Now().UnixMilli()
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "INSERT INTO vor_sender_label (sender_id, label, tenant_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?)" +
		" ON CONFLICT DO NOTHING", Args: []any{id, label, s.Tenant, now, now}})
	return err
}

// Unlabel takes the labels of these senders away.
func (s *Senders) Unlabel(ctx context.Context, ids ...string) error {
	var stmts []rq.Stmt
	for _, id := range ids {
		stmts = append(stmts, rq.Stmt{SQL: "DELETE FROM vor_sender_label WHERE tenant_id = ? AND sender_id = ?", Args: []any{s.Tenant, id}})
	}
	if len(stmts) == 0 {
		return nil
	}
	_, err := s.DB.Exec(ctx, stmts...)
	return err
}

// Heard gives when each sender was heard last, in milliseconds.
func (s *Senders) Heard(ctx context.Context) (map[string]int64, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT sender_id, heard_at FROM vor_sender_heard WHERE tenant_id = ?", Args: []any{s.Tenant}})
	if err != nil {
		return nil, err
	}
	out := map[string]int64{}
	for rows.Next() {
		var id string
		var at int64
		if err := rows.Scan(&id, &at); err != nil {
			return nil, err
		}
		out[id] = at
	}
	return out, nil
}

// Hear notes that senders were heard at a time. An earlier time than the one there changes nothing.
func (s *Senders) Hear(ctx context.Context, at int64, ids ...string) error {
	var stmts []rq.Stmt
	for _, id := range ids {
		stmts = append(stmts, rq.Stmt{SQL: "INSERT INTO vor_sender_heard (sender_id, heard_at, tenant_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?)" +
			" ON CONFLICT (tenant_id, sender_id) DO UPDATE SET heard_at = MAX(heard_at, excluded.heard_at), updated_at = excluded.updated_at",
			Args: []any{id, at, s.Tenant, at, at}})
	}
	_, err := s.DB.Exec(ctx, stmts...)
	return err
}
