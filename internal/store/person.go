package store

import (
	"context"
	"fmt"
	"time"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/vor/internal/domain"
)

// Persons are the references of persons and keys: what the ledger says of them (vor_person, vor_person_erased), and what
// finds the reference of a known person (vor_person_lookup, vor_person_key).
type Persons struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

// Applied gives the last block that the tables know, or 0.
func (s *Persons) Applied(ctx context.Context) (int64, error) {
	var n int64
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT applied FROM vor_person_applied WHERE tenant_id = ?", Args: []any{s.Tenant}})
	if err != nil || !rows.Next() {
		return 0, err
	}
	return n, rows.Scan(&n)
}

const insertPerson = "INSERT INTO vor_person (ref, commitment, block, place, tenant_id, created_at, updated_at)" +
	" SELECT ?, ?, ?, ?, ?, ?, ? WHERE %s ON CONFLICT (tenant_id, ref, commitment) DO UPDATE SET block = excluded.block," +
	" place = excluded.place, updated_at = excluded.updated_at WHERE (excluded.block, excluded.place) > (vor_person.block, vor_person.place)"

func (s *Persons) insert(c domain.Commitment, where string, args ...any) rq.Stmt {
	now := s.Clock.Now().UnixMilli()
	return rq.Stmt{SQL: fmt.Sprintf(insertPerson, where), Args: append([]any{c.Ref, c.Commit, c.Block, c.Place, s.Tenant, now, now}, args...)}
}

// Apply writes what the blocks after from and up to n say, all or nothing, and forgets who is erased. It gives false and
// writes nothing when the tables no longer stand at from: another copy was first, or an older database was put back.
func (s *Persons) Apply(ctx context.Context, from, n int64, commitments []domain.Commitment, erased []domain.Erased) (bool, error) {
	const still = "EXISTS (SELECT 1 FROM vor_person_applied WHERE tenant_id = ? AND applied = ?)"
	now := s.Clock.Now().UnixMilli()
	stmts := []rq.Stmt{{SQL: "INSERT INTO vor_person_applied (tenant_id, applied, created_at, updated_at) VALUES (?, 0, ?, ?)" +
		" ON CONFLICT DO NOTHING", Args: []any{s.Tenant, now, now}}}
	for _, c := range commitments {
		stmts = append(stmts, s.insert(c, still, s.Tenant, from))
	}
	for _, e := range erased {
		stmts = append(stmts, rq.Stmt{SQL: "INSERT INTO vor_person_erased (ref, block, tenant_id, created_at, updated_at)" +
			" SELECT ?, ?, ?, ?, ? WHERE " + still + " ON CONFLICT (tenant_id, ref) DO UPDATE SET block = excluded.block," +
			" updated_at = excluded.updated_at", Args: []any{e.Ref, e.Block, s.Tenant, now, now, s.Tenant, from}},
			rq.Stmt{SQL: "DELETE FROM vor_person_lookup WHERE tenant_id = ? AND ref = ? AND " + still, Args: []any{s.Tenant, e.Ref, s.Tenant, from}})
	}
	stmts = append(stmts, rq.Stmt{SQL: "UPDATE vor_person_applied SET applied = ?, updated_at = ? WHERE tenant_id = ? AND applied = ?",
		Args: []any{n, now, s.Tenant, from}})
	done, err := s.DB.Exec(ctx, stmts...)
	return err == nil && done[len(done)-1].RowsAffected > 0, err
}

// Add writes commitments that the ledger has and the table lost.
func (s *Persons) Add(ctx context.Context, commitments []domain.Commitment) error {
	var stmts []rq.Stmt
	for _, c := range commitments {
		stmts = append(stmts, s.insert(c, "true"))
	}
	_, err := s.DB.Exec(ctx, stmts...)
	return err
}

func (s *Persons) commitments(ctx context.Context, where string, args ...any) ([]domain.Commitment, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT ref, commitment, block, place FROM vor_person WHERE tenant_id = ?" + where +
		" ORDER BY ref, block, place", Args: append([]any{s.Tenant}, args...)})
	if err != nil {
		return nil, err
	}
	var out []domain.Commitment
	for rows.Next() {
		var c domain.Commitment
		if err := rows.Scan(&c.Ref, &c.Commit, &c.Block, &c.Place); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, nil
}

// Commitments gives those of every reference, the oldest of each first.
func (s *Persons) Commitments(ctx context.Context) ([]domain.Commitment, error) {
	return s.commitments(ctx, "")
}

// Of gives the commitments of one reference, the newest last, and the block of its tombstone, or 0.
func (s *Persons) Of(ctx context.Context, ref string) ([]domain.Commitment, int64, error) {
	list, err := s.commitments(ctx, " AND ref = ?", ref)
	if err != nil {
		return nil, 0, err
	}
	erased, err := s.blocks(ctx, "SELECT ref, block FROM vor_person_erased WHERE tenant_id = ? AND ref = ?", s.Tenant, ref)
	return list, erased[ref], err
}

func (s *Persons) blocks(ctx context.Context, sql string, args ...any) (map[string]int64, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: sql, Args: args})
	if err != nil {
		return nil, err
	}
	out := map[string]int64{}
	for rows.Next() {
		var ref string
		var n int64
		if err := rows.Scan(&ref, &n); err != nil {
			return nil, err
		}
		out[ref] = n
	}
	return out, nil
}

// Erased gives every reference that has a tombstone, and the block of it.
func (s *Persons) Erased(ctx context.Context) (map[string]int64, error) {
	return s.blocks(ctx, "SELECT ref, block FROM vor_person_erased WHERE tenant_id = ?", s.Tenant)
}

// Tied gives those of Erased that a person is still found by. An older copy of the database can bring them back.
func (s *Persons) Tied(ctx context.Context) (map[string]int64, error) {
	return s.blocks(ctx, "SELECT e.ref, e.block FROM vor_person_erased e JOIN vor_person_lookup l ON l.tenant_id = e.tenant_id AND l.ref = e.ref"+
		" WHERE e.tenant_id = ?", s.Tenant)
}

// Remaining gives those of Erased whose openings nobody has seen gone.
func (s *Persons) Remaining(ctx context.Context) (map[string]int64, error) {
	return s.blocks(ctx, "SELECT ref, block FROM vor_person_erased WHERE tenant_id = ? AND removed_at = 0", s.Tenant)
}

// Removed notes that the openings of an erased reference are gone.
func (s *Persons) Removed(ctx context.Context, ref string, at time.Time) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE vor_person_erased SET removed_at = ?, updated_at = ? WHERE tenant_id = ? AND ref = ?",
		Args: []any{at.UnixMilli(), s.Clock.Now().UnixMilli(), s.Tenant, ref}})
	return err
}

// Gone tells when the openings of an erased reference were gone. The time is zero while they may still be there.
func (s *Persons) Gone(ctx context.Context, ref string) (time.Time, error) {
	var at int64
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT removed_at FROM vor_person_erased WHERE tenant_id = ? AND ref = ?", Args: []any{s.Tenant, ref}})
	if err != nil || !rows.Next() {
		return time.Time{}, err
	}
	if err := rows.Scan(&at); err != nil || at == 0 {
		return time.Time{}, err
	}
	return time.UnixMilli(at).UTC(), nil
}

// NotErased removes a row that says a reference has a tombstone in that block.
func (s *Persons) NotErased(ctx context.Context, ref string, block int64) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "DELETE FROM vor_person_erased WHERE tenant_id = ? AND ref = ? AND block = ?", Args: []any{s.Tenant, ref, block}})
	return err
}

func (s *Persons) tie(lookup, ref string, current int) rq.Stmt {
	now := s.Clock.Now().UnixMilli()
	return rq.Stmt{SQL: "INSERT INTO vor_person_lookup (ref, lookup, current, tenant_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)" +
		" ON CONFLICT DO NOTHING", Args: []any{ref, lookup, current, s.Tenant, now, now}}
}

// Tie gives the reference of a lookup, which is ref when there was none. Of several at once one reference stays.
func (s *Persons) Tie(ctx context.Context, lookup, ref string) (string, error) {
	if _, err := s.DB.Exec(ctx, s.tie(lookup, ref, 1)); err != nil {
		return "", err
	}
	var is string
	err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT ref FROM vor_person_lookup WHERE tenant_id = ? AND lookup = ? AND current = 1",
		Args: []any{s.Tenant, lookup}}, &is)
	return is, err
}

// tieLiving is tie for a reference that has no tombstone. The row and the look for the tombstone are one statement, so an
// erasure that ends in between does not get its row back.
func (s *Persons) tieLiving(lookup, ref string, current int) rq.Stmt {
	now := s.Clock.Now().UnixMilli()
	return rq.Stmt{SQL: "INSERT INTO vor_person_lookup (ref, lookup, current, tenant_id, created_at, updated_at) SELECT ?, ?, ?, ?, ?, ?" +
		" WHERE NOT EXISTS (SELECT 1 FROM vor_person_erased WHERE tenant_id = ? AND ref = ?) ON CONFLICT DO NOTHING",
		Args: []any{ref, lookup, current, s.Tenant, now, now, s.Tenant, ref}}
}

// TieAgain writes the lookup of a reference that lost it, unless the reference has a tombstone. When the person has
// another one by now, both keep it.
func (s *Persons) TieAgain(ctx context.Context, lookup, ref string) error {
	_, err := s.DB.Exec(ctx, s.tieLiving(lookup, ref, 1), s.tieLiving(lookup, ref, 0))
	return err
}

func (s *Persons) refs(ctx context.Context, sql string, args ...any) ([]string, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: sql, Args: args})
	if err != nil {
		return nil, err
	}
	var out []string
	for rows.Next() {
		var ref string
		if err := rows.Scan(&ref); err != nil {
			return nil, err
		}
		out = append(out, ref)
	}
	return out, nil
}

// Untied gives the references of the ledger that are not erased and that no person is found by.
func (s *Persons) Untied(ctx context.Context) ([]string, error) {
	return s.refs(ctx, "SELECT DISTINCT ref FROM vor_person WHERE tenant_id = ? AND ref NOT IN (SELECT ref FROM vor_person_lookup WHERE tenant_id = ?)"+
		" AND ref NOT IN (SELECT ref FROM vor_person_erased WHERE tenant_id = ?) ORDER BY ref", s.Tenant, s.Tenant, s.Tenant)
}

// Same gives every reference of the person that has this one.
func (s *Persons) Same(ctx context.Context, ref string) ([]string, error) {
	return s.refs(ctx, "SELECT ref FROM vor_person_lookup WHERE tenant_id = ? AND lookup IN (SELECT lookup FROM vor_person_lookup"+
		" WHERE tenant_id = ? AND ref = ?) ORDER BY ref", s.Tenant, s.Tenant, ref)
}

// Refs gives every reference that a lookup finds.
func (s *Persons) Refs(ctx context.Context, lookup string) ([]string, error) {
	return s.refs(ctx, "SELECT ref FROM vor_person_lookup WHERE tenant_id = ? AND lookup = ? ORDER BY ref", s.Tenant, lookup)
}

// Untie removes what finds the person of a reference.
func (s *Persons) Untie(ctx context.Context, ref string) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "DELETE FROM vor_person_lookup WHERE tenant_id = ? AND ref = ?", Args: []any{s.Tenant, ref}})
	return err
}

// Key gives the sealed key of the lookups, or an empty text when there is none.
func (s *Persons) Key(ctx context.Context) (string, error) {
	var sealed string
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT sealed_key FROM vor_person_key WHERE tenant_id = ?", Args: []any{s.Tenant}})
	if err != nil || !rows.Next() {
		return "", err
	}
	return sealed, rows.Scan(&sealed)
}

// AddKey writes the key where there is none.
func (s *Persons) AddKey(ctx context.Context, sealed string) error {
	now := s.Clock.Now().UnixMilli()
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "INSERT INTO vor_person_key (tenant_id, sealed_key, created_at, updated_at) VALUES (?, ?, ?, ?)" +
		" ON CONFLICT (tenant_id) DO NOTHING", Args: []any{s.Tenant, sealed, now, now}})
	return err
}
