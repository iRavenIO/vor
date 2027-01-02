package store

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/iRavenIO/odin/pkg/instance"
	"github.com/iRavenIO/vor/internal/domain"
)

// Trace is a connection to the trace store. *ch.Conn is one.
type Trace interface {
	Exec(ctx context.Context, query string, args ...any) error
	Query(ctx context.Context, query string, args ...any) (driver.Rows, error)
	Insert(ctx context.Context, table string, rows [][]any) error
}

// Index is the index of one ledger in ClickHouse: tables that replace a row with the same key.
type Index struct {
	// Conn gives the connection to the store that is set now. domain.ErrNoIndex: there is none.
	Conn   func(ctx context.Context) (Trace, error)
	In     instance.Name
	Tenant string
}

// IndexTables are the tables of the index, in the order in which a block is written.
var IndexTables = []string{"records", "acts", "runs", "segments", "streams", "access", "ledger"}

// atOnce is how many rows one insert carries.
const atOnce = 20000

func (x *Index) table(name string) string { return x.In.Database("vor") + "." + name }

func (x *Index) sql(text string) string {
	return strings.ReplaceAll(text, "{vor}", x.In.Database("vor"))
}

func micros(at int64) time.Time { return time.UnixMicro(at).UTC() }

func insert(ctx context.Context, conn Trace, table string, rows [][]any) error {
	for len(rows) > 0 {
		n := min(len(rows), atOnce)
		if err := conn.Insert(ctx, table, rows[:n]); err != nil {
			return err
		}
		rows = rows[n:]
	}
	return nil
}

// one reads the single row of a statement into the targets.
func one(ctx context.Context, conn Trace, query string, args []any, into ...any) (found bool, err error) {
	rows, err := conn.Query(ctx, query, args...)
	if err != nil {
		return false, err
	}
	defer func() { _ = rows.Close() }()
	if rows.Next() {
		if err := rows.Scan(into...); err != nil {
			return false, err
		}
		found = true
	}
	return found, rows.Err()
}

// Reached gives the highest block that is wholly indexed, or 0.
func (x *Index) Reached(ctx context.Context) (int64, error) {
	conn, err := x.Conn(ctx)
	if err != nil {
		return 0, err
	}
	var n uint64
	_, err = one(ctx, conn, x.sql("SELECT toUInt64(max(n)) FROM {vor}.ledger WHERE tenant = ?"), []any{x.Tenant}, &n)
	return int64(n), err
}

// Write puts a block into the index: its records, its segments, the streams that it touched, and last its entries, in
// one insert. Until that insert the block does not count as indexed, and writing it again changes nothing.
func (x *Index) Write(ctx context.Context, b domain.IndexedBlock) error {
	conn, err := x.Conn(ctx)
	if err != nil {
		return err
	}
	at := micros(b.At)
	var rows [][]any
	for _, r := range b.Records {
		rows = append(rows, []any{x.Tenant, r.Sender, r.Stream, uint64(r.Seq), string(r.Hash16[:]), micros(r.Ts), r.Kind, r.Origin,
			r.Outcome, at, uint64(b.N)})
	}
	if err := insert(ctx, conn, x.table("records"), rows); err != nil {
		return err
	}
	rows = nil
	for _, a := range b.Acts {
		kinds, ids, by := []string{}, []string{}, []string{}
		for _, e := range a.Evidence {
			kinds, ids, by = append(kinds, e.Kind), append(ids, e.ID), append(by, e.By)
		}
		rows = append(rows, []any{x.Tenant, a.PlaceKind, a.Place, a.PlaceID, micros(a.Ts), a.Sender, a.Stream, uint64(a.Seq), a.Action, a.Class,
			a.Digest, a.For, a.By, a.Run, a.Kit, a.KitDigest, a.Policy, uint32(a.PolicyVersion), a.Grant, a.Block, kinds, ids, by, a.Trust,
			uint32(a.Closed), uint32(a.Nth), uint32(a.Most), flag(a.Try), a.Result, a.ResultRule, uint32(a.Unknown), at, uint64(b.N)})
	}
	if err := insert(ctx, conn, x.table("acts"), rows); err != nil {
		return err
	}
	rows = nil
	for _, p := range b.Parts {
		what := started
		if p.Ended {
			what = ended
		}
		kinds, epochs, seqs := []string{}, []uint64{}, []uint64{}
		for _, a := range p.Policy {
			kinds, epochs, seqs = append(kinds, a.Kind), append(epochs, uint64(a.Epoch)), append(seqs, uint64(a.Seq))
		}
		agents, told := []string{}, []string{}
		for _, a := range p.Profiles {
			agents, told = append(agents, a.Agent), append(told, a.Digest)
		}
		rows = append(rows, []any{x.Tenant, p.Run, uint32(p.Part.Part), what, micros(p.Ts), p.Sender, p.Stream, uint64(p.Seq), p.OriginKind, p.Origin,
			p.OriginEvent, p.For, list(p.Scopes), uint64(p.Credits), uint32(p.Calls), uint32(p.Seconds), list(p.Need), kinds, epochs, seqs, p.Kit,
			p.KitDigest, p.Level, p.ToolsDigest, list(p.Tools), agents, told, p.End, p.Cause, uint32(p.Sent), uint32(p.Refused), uint32(p.Held),
			uint32(p.Unsure), uint64(p.Cost), p.JournalDigest, uint32(p.Unknown), at, uint64(b.N)})
	}
	if err := insert(ctx, conn, x.table("runs"), rows); err != nil {
		return err
	}
	rows = nil
	type stream struct{ sender, id string }
	var touched []stream
	for _, s := range b.Segments {
		rows = append(rows, []any{x.Tenant, s.Sender, s.Stream, uint64(s.First), uint64(s.Last), s.Head, s.Object, s.ObjectHash,
			s.PlainHash, s.Key, uint64(s.SealSeq), s.SealTs, flag(s.Ahead), s.Class, uint64(b.N)})
		if one := (stream{s.Sender, s.Stream}); !contains(touched, one) {
			touched = append(touched, one)
		}
	}
	if err := insert(ctx, conn, x.table("segments"), rows); err != nil {
		return err
	}
	// A stream's row is counted anew from the rows of its segments and records, so that a second time gives the same.
	rows = nil
	// What came out of the ended records goes. Their segments stay: they say what the ledger says.
	gone := map[stream]uint64{}
	for _, s := range b.Ended {
		one := stream{s.Sender, s.Stream}
		for _, table := range []string{"records", "acts", "runs"} {
			if err := conn.Exec(ctx, x.sql("ALTER TABLE {vor}."+table+" DELETE WHERE tenant = ? AND sender = ? AND stream = ? AND seq <= ? "+
				"SETTINGS mutations_sync = 2"), x.Tenant, s.Sender, s.Stream, uint64(s.Last)); err != nil {
				return err
			}
		}
		if !s.Open {
			gone[one] = max(gone[one], uint64(s.Last))
		}
		if !contains(touched, one) {
			touched = append(touched, one)
		}
	}
	for _, s := range touched {
		var last, count uint64
		if _, err := one(ctx, conn, x.sql("SELECT toUInt64(max(last)), toUInt64(sum(last + 1 - first)) FROM {vor}.segments FINAL "+
			"WHERE tenant = ? AND sender = ? AND stream = ?"), []any{x.Tenant, s.sender, s.id}, &last, &count); err != nil {
			return err
		}
		var first, newest time.Time
		if _, err := one(ctx, conn, x.sql("SELECT minIf(ts, ts > toDateTime64(0, 6, 'UTC')), max(ts) FROM {vor}.records FINAL "+
			"WHERE tenant = ? AND sender = ? AND stream = ?"), []any{x.Tenant, s.sender, s.id}, &first, &newest); err != nil {
			return err
		}
		state := domain.StreamOpen
		if gone[s] > 0 && gone[s] >= last {
			state = domain.StreamDeleted
		}
		rows = append(rows, []any{x.Tenant, s.sender, s.id, first.UTC(), newest.UTC(), last, count, state})
	}
	if err := insert(ctx, conn, x.table("streams"), rows); err != nil {
		return err
	}
	rows = nil
	for _, a := range b.Accesses {
		rows = append(rows, []any{x.Tenant, uint64(b.N), uint32(a.I), at, a.ID, a.What, a.Sender, a.Stream, a.Ref, a.For})
	}
	if err := insert(ctx, conn, x.table("access"), rows); err != nil {
		return err
	}
	rows = nil
	for _, e := range b.Entries {
		rows = append(rows, []any{x.Tenant, uint64(b.N), uint32(e.I), at, e.Kind, e.Sender, e.Stream})
	}
	return insert(ctx, conn, x.table("ledger"), rows)
}

// The two events of a part of a run, as the table runs names them.
const (
	started = "started"
	ended   = "ended"
)

// list is a list that is never nil.
func list(all []string) []string { return append([]string{}, all...) }

// findings are the statements that look for what does not fit, by the kind. Each takes the ledger, two times and the ledger again.
var findings = map[string]string{
	domain.Unstarted: "SELECT run, '', part FROM {vor}.runs FINAL WHERE tenant = ? AND received_at > ? AND received_at <= ? AND what = 'ended' " +
		"AND (run, part) NOT IN (SELECT run, part FROM {vor}.runs WHERE tenant = ? AND what = 'started') ORDER BY run, part LIMIT ?",
	domain.Outside: "SELECT DISTINCT a.run, a.action, toUInt32(0) FROM (SELECT run, toString(action) AS action FROM {vor}.acts FINAL " +
		"WHERE tenant = ? AND received_at > ? AND received_at <= ? AND run != '') AS a INNER JOIN (SELECT run, groupUniqArrayArray(tools) AS named " +
		"FROM {vor}.runs WHERE tenant = ? AND what = 'started' AND notEmpty(tools) GROUP BY run) AS r ON a.run = r.run " +
		"WHERE NOT has(r.named, a.action) ORDER BY a.run, a.action LIMIT ?",
}

// Findings gives what does not fit of a kind, among the events that Vör took between two times.
func (x *Index) Findings(ctx context.Context, kind string, from, to time.Time, most int) (out []domain.Finding, err error) {
	query, ok := findings[kind]
	if !ok {
		return nil, errors.New("store: not a kind of finding")
	}
	conn, err := x.Conn(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := conn.Query(ctx, x.sql(query), x.Tenant, from.UTC(), to.UTC(), x.Tenant, uint64(most))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var f domain.Finding
		var part uint32
		if err := rows.Scan(&f.Run, &f.Action, &part); err != nil {
			return nil, err
		}
		f.Part = int64(part)
		out = append(out, f)
	}
	return out, rows.Err()
}

func flag(is bool) uint8 {
	if is {
		return 1
	}
	return 0
}

func contains[T comparable](all []T, one T) bool {
	for _, is := range all {
		if is == one {
			return true
		}
	}
	return false
}

// Newest gives the newest block with an entry that names a stream, as far as the index knows, and how far the index has
// reached. It is the block of the newest segment, or a later block with an entry of another kind for the
// stream. That somebody read the stream says nothing of its state, so such an entry does not count.
func (x *Index) Newest(ctx context.Context, device, stream string) (block, reached int64, found bool, err error) {
	conn, err := x.Conn(ctx)
	if err != nil {
		return 0, 0, false, err
	}
	if reached, err = x.Reached(ctx); err != nil {
		return 0, 0, false, err
	}
	var n, later uint64
	found, err = one(ctx, conn, x.sql("SELECT block FROM {vor}.segments FINAL WHERE tenant = ? AND sender = ? AND stream = ? "+
		"ORDER BY first DESC LIMIT 1"), []any{x.Tenant, device, stream}, &n)
	if err != nil {
		return 0, 0, false, err
	}
	if _, err = one(ctx, conn, x.sql("SELECT toUInt64(max(n)) FROM {vor}.ledger FINAL WHERE tenant = ? AND n > ? AND sender = ? AND stream = ?"+
		" AND kind != 'access'"),
		[]any{x.Tenant, n, device, stream}, &later); err != nil {
		return 0, 0, false, err
	}
	return int64(max(n, later)), reached, found || later > 0, nil
}

// Held gives the first 16 bytes of the hash of each record of a stream from first to last that the index has, by its
// sequence, and how far the index has reached.
func (x *Index) Held(ctx context.Context, device, stream string, first, last int64) (hashes map[int64][16]byte, reached int64, err error) {
	conn, err := x.Conn(ctx)
	if err != nil {
		return nil, 0, err
	}
	if reached, err = x.Reached(ctx); err != nil {
		return nil, 0, err
	}
	rows, err := conn.Query(ctx, x.sql("SELECT seq, hash16 FROM {vor}.records FINAL WHERE tenant = ? AND sender = ? AND stream = ? "+
		"AND seq >= ? AND seq <= ?"), x.Tenant, device, stream, uint64(max(first, 0)), uint64(max(last, 0)))
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = rows.Close() }()
	hashes = map[int64][16]byte{}
	for rows.Next() {
		var seq uint64
		var hash string
		if err := rows.Scan(&seq, &hash); err != nil {
			return nil, 0, err
		}
		var is [16]byte
		if copy(is[:], hash) != len(is) {
			return nil, 0, errors.New("store: a hash of the index has not 16 bytes")
		}
		hashes[int64(seq)] = is
	}
	return hashes, reached, rows.Err()
}

// Covering gives the block and the object of the segment that holds a record of a stream, as the index has them.
func (x *Index) Covering(ctx context.Context, device, stream string, seq int64) (block int64, object string, found bool, err error) {
	conn, err := x.Conn(ctx)
	if err != nil {
		return 0, "", false, err
	}
	var n uint64
	found, err = one(ctx, conn, x.sql("SELECT block, object FROM {vor}.segments FINAL WHERE tenant = ? AND sender = ? AND stream = ? "+
		"AND first <= ? AND last >= ? ORDER BY first DESC LIMIT 1"), []any{x.Tenant, device, stream, uint64(max(seq, 0)), uint64(max(seq, 0))}, &n, &object)
	return int64(n), object, found, err
}

// Empty removes every row of this ledger from the tables, and answers when they are gone.
func (x *Index) Empty(ctx context.Context) error {
	conn, err := x.Conn(ctx)
	if err != nil {
		return err
	}
	// The entries go first: with them gone the index has reached nothing, whatever else is still there.
	for _, table := range []string{"ledger", "access", "streams", "segments", "runs", "acts", "records"} {
		if err := conn.Exec(ctx, x.sql("ALTER TABLE {vor}."+table+" DELETE WHERE tenant = ? SETTINGS mutations_sync = 2"), x.Tenant); err != nil {
			return err
		}
	}
	return nil
}

// dumps are the statements that give a table as text, one line for a row, in the order of its key. A time is given in
// microseconds and the hash in hex, so that two dumps can be compared as they are.
var dumps = map[string]string{
	"records": "SELECT concat(sender, ' ', stream, ' ', toString(seq), ' ', hex(hash16), ' ', toString(toUnixTimestamp64Micro(ts)), ' ', " +
		"kind, ' ', origin, ' ', outcome, ' ', toString(toUnixTimestamp64Micro(received_at)), ' ', toString(block)) " +
		"FROM {vor}.records FINAL WHERE tenant = ? ORDER BY sender, stream, seq",
	"acts": "SELECT concat(place_kind, ' ', place, ' ', place_id, ' ', toString(toUnixTimestamp64Micro(ts)), ' ', sender, ' ', stream, ' ', toString(seq), ' ', " +
		"action, ' ', class, ' ', digest, ' ', for_ref, ' ', by_ref, ' ', run, ' ', kit, ' ', kit_digest, ' ', policy, ' ', toString(policy_version), ' ', " +
		"grant_id, ' ', rule_block, ' ', toString(evidence_kind), ' ', toString(evidence_id), ' ', toString(evidence_by), ' ', trust, ' ', toString(closed), " +
		"' ', toString(nth), ' ', toString(most), ' ', toString(try), ' ', result, ' ', result_rule, ' ', toString(unknown), ' ', toString(toUnixTimestamp64Micro(received_at)), ' ', toString(block)) " +
		"FROM {vor}.acts FINAL WHERE tenant = ? ORDER BY place_kind, place, place_id, ts, sender, stream, seq",
	"runs": "SELECT concat(run, ' ', toString(part), ' ', what, ' ', toString(toUnixTimestamp64Micro(ts)), ' ', sender, ' ', stream, ' ', toString(seq), ' ', " +
		"origin_kind, ' ', origin, ' ', origin_event, ' ', for_ref, ' ', toString(scopes), ' ', toString(credits), ' ', toString(calls), ' ', toString(seconds), " +
		"' ', toString(need), ' ', toString(policy_kind), ' ', toString(policy_epoch), ' ', toString(policy_seq), ' ', kit, ' ', kit_digest, ' ', level, ' ', " +
		"tools_digest, ' ', toString(tools), ' ', toString(profile_agent), ' ', toString(profile_digest), ' ', end, ' ', cause, ' ', toString(sent), ' ', " +
		"toString(refused), ' ', toString(held), ' ', toString(unsure), ' ', toString(cost), ' ', journal_digest, ' ', toString(unknown), ' ', " +
		"toString(toUnixTimestamp64Micro(received_at)), ' ', toString(block)) FROM {vor}.runs FINAL WHERE tenant = ? ORDER BY run, part, what, sender, stream, seq",
	"segments": "SELECT concat(sender, ' ', stream, ' ', toString(first), ' ', toString(last), ' ', head, ' ', object, ' ', object_hash, ' ', " +
		"plain_hash, ' ', key, ' ', toString(seal_seq), ' ', toString(seal_ts), ' ', toString(ahead), ' ', class, ' ', toString(block)) " +
		"FROM {vor}.segments FINAL WHERE tenant = ? ORDER BY sender, stream, first",
	"streams": "SELECT concat(sender, ' ', stream, ' ', toString(toUnixTimestamp64Micro(first_ts)), ' ', " +
		"toString(toUnixTimestamp64Micro(last_ts)), ' ', toString(last_seq), ' ', toString(records), ' ', state) " +
		"FROM {vor}.streams FINAL WHERE tenant = ? ORDER BY sender, stream",
	"access": "SELECT concat(toString(n), ' ', toString(i), ' ', toString(toUnixTimestamp64Micro(at)), ' ', id, ' ', what, ' ', sender, ' ', stream, ' ', " +
		"ref, ' ', for_ref) FROM {vor}.access FINAL WHERE tenant = ? ORDER BY n, i",
	"ledger": "SELECT concat(toString(n), ' ', toString(i), ' ', toString(toUnixTimestamp64Micro(at)), ' ', kind, ' ', sender, ' ', stream) " +
		"FROM {vor}.ledger FINAL WHERE tenant = ? ORDER BY n, i",
}

// Dump gives every row of a table of this ledger as text. It is for comparing the index with itself, before and after it
// is built again.
func (x *Index) Dump(ctx context.Context, table string) ([]string, error) {
	query, ok := dumps[table]
	if !ok {
		return nil, errors.New("store: not a table of the index")
	}
	conn, err := x.Conn(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := conn.Query(ctx, x.sql(query), x.Tenant)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			return nil, err
		}
		out = append(out, line)
	}
	return out, rows.Err()
}
