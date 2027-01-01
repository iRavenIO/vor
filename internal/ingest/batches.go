package ingest

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/segment"
)

const (
	// batchesAMinute is how many batches one sender may post in a minute.
	batchesAMinute = 120
	// aheadBy is how far the time of a seal may be before that of Vör without a word in the entry.
	aheadBy = 10 * time.Minute
	// storeRetry is what a sender is told to wait when a store is away, in seconds.
	storeRetry = 30

	// OrphanedAlert is raised when many segments of one day were written and never entered.
	OrphanedAlert = "vor.segments.orphaned"
	orphansADay   = 100
	// RefusingAlert is raised while batches have been refused for refusingAfter because a store is away.
	RefusingAlert = "vor.ingest.refusing"
	refusingAfter = 5 * time.Minute
)

// Segments writes the segments. *segment.Store is one.
type Segments interface {
	Write(ctx context.Context, area segment.Area, s segment.Stream, at time.Time, c segment.Content) (segment.Written, error)
}

// Appender takes the entry of a segment. *ledger.Ledger is one.
type Appender interface {
	Append(ctx context.Context, entries ...record.Value) (*ledger.Receipt, error)
}

// Taken is what a held batch is answered with.
type Taken struct {
	Stream   string
	Accepted int
	// Seq and Hash are the head of the stream after the batch, and Block the block of its entry.
	Seq     int64
	Hash    record.Hash
	Block   int64
	Receipt *ledger.Receipt
}

// reasonOf says why a record is not the one that its place asks for.
func reasonOf(line []byte, want record.Envelope) string {
	r, err := record.Read(line)
	if err != nil {
		return reasonForm
	}
	text := func(name string) string { t, _ := r.Get(name).Text(); return t }
	if text("schema") != want.Schema || text("device_id") != want.Sender || text("run_id") != want.Stream {
		return reasonEnvelope
	}
	return reasonLink
}

// links checks every record against its place in the stream: the sender, the run, the next sequence and the hash of the
// one before it. The first record says itself what is before it; the held head is compared with that later.
func links(b Batch) (prev, head record.Hash, err error) {
	before := ""
	if b.First > 1 {
		first, err := record.Read(b.Records[0])
		if err != nil {
			return prev, head, refusal(reasonForm, b.First)
		}
		before, _ = first.Get("prev_hash").Text()
		var ok bool
		if prev, ok = record.ParseHash(before); !ok {
			return prev, head, refusal(reasonLink, b.First)
		}
	}
	for i, line := range b.Records {
		seq := b.First + int64(i)
		want := record.Envelope{Schema: b.RecordSchema, Sender: b.Device, Stream: b.Stream, Sequence: seq, Prev: before}
		hash, err := want.Check(line, nil)
		if err != nil {
			return prev, head, refusal(reasonOf(line, want), seq)
		}
		head, before = hash, hash.String()
	}
	return prev, head, nil
}

// sealed opens every seal with the keys of the sender and finds the one that covers the last record. A seal is of this
// sender and this run, and the record at its number has its hash. A seal below the batch proves nothing here and is only
// checked for its signatures.
func sealed(b Batch, keys record.Keys) (seq, ts int64, err error) {
	covered := false
	for _, signed := range b.Seals {
		seal, err := record.OpenSeal(signed, record.PolicyHybrid, keys)
		if err != nil || seal.DeviceID != b.Device || seal.Scope != record.ScopeRun || seal.RunID != b.Stream ||
			seal.Seq > b.Last() || seal.Seq < b.First-1 {
			return 0, 0, refusal(reasonSeal, 0)
		}
		if seal.Seq < b.First {
			continue // the record before the batch: the held head answers for it
		}
		if seal.Head != record.HashOf(b.Records[seal.Seq-b.First]) {
			return 0, 0, refusal(reasonHash, seal.Seq)
		}
		if seal.Seq == b.Last() {
			covered, seq, ts = true, seal.Seq, seal.Ts
		}
	}
	if !covered {
		return 0, 0, refusal(reasonSeal, b.Last())
	}
	return seq, ts, nil
}

func keysOf(is domain.Sender) (record.Keys, error) {
	var keys []record.PublicKey
	for _, k := range is.Keys {
		key, err := record.NewPublicKey(k.Alg, k.Public)
		if err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	return record.KeysOf(keys...), nil
}

// away makes the answer to a batch that a store could not take, and notes since when that is so.
func (s *Service) away(ctx context.Context, err error) error {
	if errs.Is(err, "key_service_unavailable") {
		return errs.New("key_service_unavailable")
	}
	now := s.Clock.Now()
	since := s.refusing.Load()
	if since == 0 {
		s.refusing.CompareAndSwap(0, now.UnixNano())
	} else if now.Sub(time.Unix(0, since)) >= refusingAfter && s.Alerts != nil {
		if s.Alerts.Raise(ctx, RefusingAlert, map[string]any{"since": time.Unix(0, since).UTC().Format(time.RFC3339)}) != nil {
			logx.Event(ctx, "ingest.alert_not_raised")
		}
	}
	logx.Event(ctx, "ingest.store_away", logx.ErrorKind("store"))
	return errs.New("store_unavailable", map[string]any{"store": "objects", "retry_after": storeRetry})
}

// back notes that a batch was held, so the stores answer.
func (s *Service) back(ctx context.Context) {
	if s.refusing.Swap(0) != 0 && s.Alerts != nil {
		if s.Alerts.Clear(ctx, RefusingAlert) != nil {
			logx.Event(ctx, "ingest.alert_not_cleared")
		}
	}
}

// orphan counts a segment that was written and that no entry names. It stays where it is.
func (s *Service) orphan(ctx context.Context) {
	s.orphans.Add(1)
	logx.Event(ctx, "ingest.segment_orphaned")
	day := s.Clock.Now().UTC().Format("2006-01-02")
	n, err := s.Cache.Incr(ctx, cache.Key("vor", "orphans", day), 48*time.Hour)
	if err == nil && n >= orphansADay && s.Alerts != nil {
		if s.Alerts.Raise(ctx, OrphanedAlert, map[string]any{"day": day, "count": n}) != nil {
			logx.Event(ctx, "ingest.alert_not_raised")
		}
	}
}

// Orphans is how many segments this copy wrote that no entry names, since its start.
func (s *Service) Orphans() float64 { return float64(s.orphans.Load()) }

// Take holds a batch: it checks every record and seal, writes the stretch as a segment, enters it in the ledger and gives
// the receipt. After any error nothing of the batch is entered.
func (s *Service) Take(ctx context.Context, by caller, b Batch) (Taken, error) {
	var prev, last record.Hash
	for round := range tries {
		now, err := s.current(ctx)
		if err != nil {
			return Taken{}, err
		}
		is, ok := now.device(b.Device)
		if ok {
			ok, err = s.mine(ctx, by, is)
		}
		if err != nil {
			return Taken{}, err
		}
		if !ok {
			return Taken{}, errs.New("sender_not_found")
		}
		switch is.State {
		case domain.SenderPending:
			return Taken{}, errs.New("sender_pending")
		case domain.SenderRetired:
			return Taken{}, errs.New("sender_retired")
		}
		if round == 0 {
			n, err := s.Cache.Incr(ctx, cache.Key("vor", "batches", is.ID), time.Minute)
			if err != nil {
				return Taken{}, err
			}
			if n > batchesAMinute {
				return Taken{}, errs.New("rate_limited", map[string]any{"retry_after": 60})
			}
			// Nothing of the body is worked on before the caller is known to own a sender that may send.
			if prev, last, err = links(b); err != nil {
				return Taken{}, err
			}
		}
		keys, err := keysOf(is)
		if err != nil {
			return Taken{}, err
		}
		sealSeq, sealTs, err := sealed(b, keys)
		if err != nil {
			return Taken{}, err
		}
		held, err := s.head(ctx, is, b.Stream)
		if err != nil {
			return Taken{}, err
		}
		switch {
		case b.First > held.seq+1:
			have := map[string]any{"seq": held.seq}
			if held.seq > 0 {
				have["hash"] = held.hash.String()
			}
			return Taken{}, errs.New("stream_gap", map[string]any{"have": have})
		case b.First <= held.seq:
			// Records that are held already are answered by a later version.
			return Taken{}, errs.New("store_unavailable", map[string]any{"store": "repeats", "retry_after": storeRetry})
		case prev != held.hash:
			return Taken{}, refusal(reasonLink, b.First)
		}
		at := s.Clock.Now()
		w, err := s.Segments.Write(ctx, segment.Held, segment.Stream{Owner: is.Owner, Device: is.DeviceID, ID: b.Stream}, at,
			segment.Content{RecordSchema: b.RecordSchema, First: b.First, Last: b.Last(), Prev: prev, Head: last,
				Records: b.Records, Seals: b.Seals})
		if errors.Is(err, segment.ErrDamaged) || errors.Is(err, segment.ErrKeyGone) {
			return Taken{}, err // the key of the stream is not what it was: waiting does not help
		}
		if err != nil {
			return Taken{}, s.away(ctx, err)
		}
		members := []record.Member{text("kind", ledger.KindSegment), text("device_id", is.DeviceID), text("stream", b.Stream),
			record.Field("first", record.WholeValue(b.First)), record.Field("last", record.WholeValue(b.Last())),
			text("head", last.String()), text("object", w.Object), text("object_hash", w.ObjectHash),
			text("plain_hash", w.PlainHash), text("key", w.Key),
			record.Field("seal_seq", record.WholeValue(sealSeq)), record.Field("seal_ts", record.WholeValue(sealTs))}
		if time.UnixMicro(sealTs).Sub(at) > aheadBy {
			members = append(members, record.Field("ahead", record.BoolValue(true)))
		}
		if is.Class != domain.DefaultClass {
			members = append(members, text("class", is.Class))
		}
		receipt, err := s.append1(ctx, record.ObjectValue(members...))
		if err != nil {
			// The segment is in the store, and no entry names it. It is never entered later and never removed.
			s.orphan(ctx)
		}
		if errors.Is(err, ledger.ErrDropped) {
			continue // another copy was first, or the sender changed: the batch is judged again from the start
		}
		if err != nil {
			return Taken{}, err
		}
		s.back(ctx)
		return Taken{Stream: b.Stream, Accepted: len(b.Records), Seq: b.Last(), Hash: last, Block: receipt.Block, Receipt: receipt}, nil
	}
	return Taken{}, errs.New("store_unavailable", map[string]any{"store": "ledger", "retry_after": storeRetry})
}

func (s *Service) append1(ctx context.Context, entry record.Value) (*ledger.Receipt, error) {
	ctx, cancel := context.WithTimeout(ctx, actFor)
	defer cancel()
	return s.Chain.Append(ctx, entry)
}

// counters of the service. They are in a type of their own so that a Service can still be made as a literal.
type counters struct {
	orphans  atomic.Int64
	refusing atomic.Int64 // since when batches are refused because a store is away, in nanoseconds, or 0
}
