package store

import (
	"context"
	"encoding/base64"
	"errors"
	"strings"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/vor/internal/domain"
)

const listed = "SELECT s.id, s.device_id, s.owner_ref, s.sort, s.state, s.class, s.previous, s.enrolled_block, s.next_class, s.next_from, COALESCE(l.label, '')" +
	" FROM vor_sender s LEFT JOIN vor_sender_label l ON l.tenant_id = s.tenant_id AND l.sender_id = s.id WHERE s.tenant_id = ?"

// List gives senders in the order of their ids, after one id, at most limit. state and owner narrow it when they are set.
func (s *Senders) List(ctx context.Context, state, owner, after string, limit int) ([]domain.Listed, error) {
	return s.listed(ctx, rq.Stmt{SQL: listed + " AND (? = '' OR s.state = ?) AND (? = '' OR s.owner_ref = ?) AND s.id > ? ORDER BY s.id LIMIT ?",
		Args: []any{s.Tenant, state, state, owner, owner, after, limit}})
}

// One gives a sender by its id.
func (s *Senders) One(ctx context.Context, id string) (domain.Listed, bool, error) {
	all, err := s.listed(ctx, rq.Stmt{SQL: listed + " AND s.id = ?", Args: []any{s.Tenant, id}})
	if err != nil || len(all) == 0 {
		return domain.Listed{}, false, err
	}
	return all[0], true, nil
}

func (s *Senders) listed(ctx context.Context, stmt rq.Stmt) ([]domain.Listed, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, stmt)
	if err != nil {
		return nil, err
	}
	var out []domain.Listed
	at := map[string]int{}
	for rows.Next() {
		var is domain.Listed
		if err := rows.Scan(&is.ID, &is.DeviceID, &is.Owner, &is.Sort, &is.State, &is.Class, &is.Previous, &is.Block, &is.Next, &is.NextFrom, &is.Label); err != nil {
			return nil, err
		}
		at[is.ID] = len(out)
		out = append(out, is)
	}
	if len(out) == 0 {
		return nil, nil
	}
	args := []any{s.Tenant}
	for _, is := range out {
		args = append(args, is.ID)
	}
	keys, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT sender_id, alg, key_id, public_key, from_block, until_block FROM vor_sender_key" +
		" WHERE tenant_id = ? AND sender_id IN (?" + strings.Repeat(", ?", len(out)-1) + ") ORDER BY sender_id, from_block, alg, key_id", Args: args})
	if err != nil {
		return nil, err
	}
	for keys.Next() {
		var k domain.SenderKey
		var of, public string
		if err := keys.Scan(&of, &k.Alg, &k.ID, &public, &k.From, &k.Until); err != nil {
			return nil, err
		}
		k.Public, _ = base64.StdEncoding.DecodeString(public)
		take(&out[at[of]].Sender, k)
	}
	return out, nil
}

const streamRow = "SELECT sender, stream, toUnixTimestamp64Micro(first_ts), toUnixTimestamp64Micro(last_ts), last_seq, records, state" +
	" FROM {vor}.streams FINAL WHERE tenant = ?"

func scanStream(rows interface{ Scan(...any) error }) (domain.Stream, error) {
	var is domain.Stream
	var seq, records uint64
	err := rows.Scan(&is.Device, &is.ID, &is.First, &is.Last, &seq, &records, &is.State)
	is.Seq, is.Records = int64(seq), int64(records)
	return is, err
}

// Streams lists streams in the order of sender and stream, after one of them, at most limit. device and state narrow it
// when they are set, and from and to (microseconds, 0 for none) to the streams with a record in that time.
func (x *Index) Streams(ctx context.Context, device, state string, from, to int64, afterDevice, afterStream string, limit int) ([]domain.Stream, error) {
	conn, err := x.Conn(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := conn.Query(ctx, x.sql(streamRow+" AND (? = '' OR sender = ?) AND (? = '' OR state = ?)"+
		" AND (? = 0 OR toUnixTimestamp64Micro(last_ts) >= ?) AND (? = 0 OR toUnixTimestamp64Micro(first_ts) <= ?)"+
		" AND (sender, stream) > (?, ?) ORDER BY sender, stream LIMIT ?"),
		x.Tenant, device, device, state, state, from, from, to, to, afterDevice, afterStream, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []domain.Stream
	for rows.Next() {
		is, err := scanStream(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, is)
	}
	return out, rows.Err()
}

// Stream gives one stream with its head and its seals. False: the index has no such stream.
func (x *Index) Stream(ctx context.Context, device, stream string) (domain.StreamHead, bool, error) {
	conn, err := x.Conn(ctx)
	if err != nil {
		return domain.StreamHead{}, false, err
	}
	var out domain.StreamHead
	rows, err := conn.Query(ctx, x.sql(streamRow+" AND sender = ? AND stream = ?"), x.Tenant, device, stream)
	if err != nil {
		return out, false, err
	}
	found := rows.Next()
	if found {
		out.Stream, err = scanStream(rows)
	}
	err = errors.Join(err, rows.Err(), rows.Close())
	if err != nil || !found {
		return out, false, err
	}
	var seals, seq, block uint64
	if _, err := one(ctx, conn, x.sql("SELECT toUInt64(count()), toUInt64(max(seal_seq)), toInt64(max(seal_ts)), toUInt64(max(block))"+
		" FROM {vor}.segments FINAL WHERE tenant = ? AND sender = ? AND stream = ?"), []any{x.Tenant, device, stream},
		&seals, &seq, &out.SealTs, &block); err != nil {
		return out, false, err
	}
	out.Seals, out.SealSeq, out.Block = int64(seals), int64(seq), int64(block)
	_, err = one(ctx, conn, x.sql("SELECT head FROM {vor}.segments FINAL WHERE tenant = ? AND sender = ? AND stream = ? ORDER BY first DESC LIMIT 1"),
		[]any{x.Tenant, device, stream}, &out.Head)
	return out, err == nil, err
}

// Records gives what the index holds of the records of a stream from a sequence on, at most limit. kind narrows it when
// it is set.
func (x *Index) Records(ctx context.Context, device, stream string, from int64, kind string, limit int) ([]domain.Held, error) {
	conn, err := x.Conn(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := conn.Query(ctx, x.sql("SELECT seq, hash16, toUnixTimestamp64Micro(ts), kind, origin, outcome, toUnixTimestamp64Micro(received_at), block"+
		" FROM {vor}.records FINAL WHERE tenant = ? AND sender = ? AND stream = ? AND seq >= ? AND (? = '' OR kind = ?) ORDER BY seq LIMIT ?"),
		x.Tenant, device, stream, uint64(max(from, 0)), kind, kind, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []domain.Held
	for rows.Next() {
		var is domain.Held
		var seq, block uint64
		var hash string
		if err := rows.Scan(&seq, &hash, &is.Ts, &is.Kind, &is.Origin, &is.Outcome, &is.Received, &block); err != nil {
			return nil, err
		}
		if copy(is.Hash16[:], hash) != len(is.Hash16) {
			return nil, errors.New("store: a hash of the index has not 16 bytes")
		}
		is.Seq, is.Block = int64(seq), int64(block)
		out = append(out, is)
	}
	return out, rows.Err()
}

// Stretches names the segments that hold the records from first to last of a stream, in order.
func (x *Index) Stretches(ctx context.Context, device, stream string, first, last int64) ([]domain.Stretch, error) {
	conn, err := x.Conn(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := conn.Query(ctx, x.sql("SELECT first, last, object, key, block FROM {vor}.segments FINAL WHERE tenant = ? AND sender = ? AND stream = ?"+
		" AND last >= ? AND first <= ? ORDER BY first"), x.Tenant, device, stream, uint64(max(first, 0)), uint64(max(last, 0)))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []domain.Stretch
	for rows.Next() {
		var is domain.Stretch
		var from, to, block uint64
		if err := rows.Scan(&from, &to, &is.Object, &is.Key, &block); err != nil {
			return nil, err
		}
		is.First, is.Last, is.Block = int64(from), int64(to), int64(block)
		out = append(out, is)
	}
	return out, rows.Err()
}

// About gives the blocks that hold an entry about a sender and no stream, about one of its streams or about its
// installation log, and the blocks that begin an epoch, in order. Who read the stream is no part of it.
func (x *Index) About(ctx context.Context, device, stream string) ([]int64, error) {
	conn, err := x.Conn(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := conn.Query(ctx, x.sql("SELECT DISTINCT n FROM {vor}.ledger FINAL WHERE tenant = ? AND (kind = 'epoch' OR (sender = ?"+
		" AND (stream = '' OR stream = ? OR stream = ?) AND kind != 'access')) ORDER BY n"), x.Tenant, device, stream, record.StreamInstall)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []int64
	for rows.Next() {
		var n uint64
		if err := rows.Scan(&n); err != nil {
			return nil, err
		}
		out = append(out, int64(n))
	}
	return out, rows.Err()
}

// Stamps gives the newest block before first that holds a time stamp, and the next ones after last, at most most of them, in
// order.
func (x *Index) Stamps(ctx context.Context, first, last int64, most int) ([]int64, error) {
	conn, err := x.Conn(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := conn.Query(ctx, x.sql("SELECT n FROM (SELECT DISTINCT n FROM {vor}.ledger FINAL WHERE tenant = ? AND kind = 'timestamp' AND n < ?"+
		" ORDER BY n DESC LIMIT 1 UNION ALL SELECT DISTINCT n FROM {vor}.ledger FINAL WHERE tenant = ? AND kind = 'timestamp' AND n > ?"+
		" ORDER BY n LIMIT ?) ORDER BY n"), x.Tenant, uint64(first), x.Tenant, uint64(last), uint64(most))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []int64
	for rows.Next() {
		var n uint64
		if err := rows.Scan(&n); err != nil {
			return nil, err
		}
		out = append(out, int64(n))
	}
	return out, rows.Err()
}

// Accesses gives the places of the entries access that were asked for, in the order of the ledger.
func (x *Index) Accesses(ctx context.Context, asked domain.AccessAsked) ([]domain.AccessAt, error) {
	conn, err := x.Conn(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := conn.Query(ctx, x.sql("SELECT id, n, i FROM {vor}.access FINAL WHERE tenant = ? AND (? = '' OR sender = ?) AND (? = '' OR stream = ?)"+
		" AND (? = '' OR ref = ? OR for_ref = ?) AND (? = 0 OR toUnixTimestamp64Micro(at) >= ?) AND (? = 0 OR toUnixTimestamp64Micro(at) <= ?)"+
		" AND (n > ? OR (n = ? AND i > ?)) ORDER BY n, i LIMIT ?"), x.Tenant, asked.Device, asked.Device, asked.Stream, asked.Stream,
		asked.Ref, asked.Ref, asked.Ref, asked.From, asked.From, asked.To, asked.To,
		uint64(max(asked.After.Block, 0)), uint64(max(asked.After.Block, 0)), asked.After.Place, asked.Limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []domain.AccessAt
	for rows.Next() {
		var is domain.AccessAt
		var n uint64
		var i uint32
		if err := rows.Scan(&is.ID, &n, &i); err != nil {
			return nil, err
		}
		is.Block, is.Place = int64(n), int(i)
		out = append(out, is)
	}
	return out, rows.Err()
}

// Counts says how much a sender has sent, as far as the index knows.
func (x *Index) Counts(ctx context.Context, device string) (domain.Counts, error) {
	conn, err := x.Conn(ctx)
	if err != nil {
		return domain.Counts{}, err
	}
	var out domain.Counts
	var streams, records uint64
	if _, err := one(ctx, conn, x.sql("SELECT toUInt64(count()), toUInt64(sum(records)) FROM {vor}.streams FINAL WHERE tenant = ? AND sender = ?"),
		[]any{x.Tenant, device}, &streams, &records); err != nil {
		return out, err
	}
	out.Streams, out.Records = int64(streams), int64(records)
	_, err = one(ctx, conn, x.sql("SELECT toInt64(max(toUnixTimestamp64Micro(received_at))) FROM {vor}.records WHERE tenant = ? AND sender = ?"),
		[]any{x.Tenant, device}, &out.Last)
	return out, err
}

// IDs gives the id of the sender of each device that has one.
func (s *Senders) IDs(ctx context.Context, devices []string) (map[string]string, error) {
	out := map[string]string{}
	if len(devices) == 0 {
		return out, nil
	}
	args := []any{s.Tenant}
	for _, d := range devices {
		args = append(args, d)
	}
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT device_id, id FROM vor_sender WHERE tenant_id = ? AND device_id IN (?" +
		strings.Repeat(", ?", len(devices)-1) + ")", Args: args})
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var device, id string
		if err := rows.Scan(&device, &id); err != nil {
			return nil, err
		}
		out[device] = id
	}
	return out, nil
}
