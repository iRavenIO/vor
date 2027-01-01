package ingest

import (
	"context"
	"errors"
	"slices"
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

// Segments writes the segments, and finds, reads and removes the ones that wait. *segment.Store is one.
type Segments interface {
	Write(ctx context.Context, area segment.Area, s segment.Stream, at time.Time, c segment.Content) (segment.Written, error)
	Waiting(ctx context.Context, device string) (map[string][]segment.Waited, error)
	ReadWaiting(ctx context.Context, s segment.Stream, w segment.Waited) (segment.Content, error)
	Remove(ctx context.Context, object string) error
	RemoveOld(ctx context.Context, before time.Time) (int, error)
	Beyond(ctx context.Context, s segment.Stream, seq int64) (bool, error)
}

// Appender takes the entry of a segment. *ledger.Ledger is one.
type Appender interface {
	Append(ctx context.Context, entries ...record.Value) (*ledger.Receipt, error)
}

// Taken is what a batch is answered with.
type Taken struct {
	Stream string
	// Accepted are the records of the batch that the receipt covers, and Waiting those that wait for a seal.
	Accepted, Waiting int
	// Seq and Hash are the held head of the stream after the batch, and Block the block of its entry. Receipt is nil when
	// the batch brought nothing into the ledger.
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

// covering is the newest seal of a batch that Vör verified.
type covering struct {
	// seq is the record that it covers, which can be the one before the batch, and ts the time that it says.
	seq, ts int64
	found   bool
}

// sealed opens every seal with the keys of the sender and gives the newest. A seal is of this sender and this run, and
// the record at its number has its hash. One of the record before the batch must name the hash that the first record
// names: it covers what waits. A batch without a seal is no fault: its records wait.
func sealed(b Batch, keys record.Keys, prev record.Hash) (newest covering, err error) {
	for _, signed := range b.Seals {
		seal, err := record.OpenSeal(signed, record.PolicyHybrid, keys)
		if err != nil || seal.DeviceID != b.Device || seal.Scope != record.ScopeRun || seal.RunID != b.Stream ||
			seal.Seq > b.Last() || seal.Seq < b.First-1 || seal.Seq < 1 {
			return covering{}, refusal(reasonSeal, 0)
		}
		claimed := prev
		if seal.Seq >= b.First {
			claimed = record.HashOf(b.Records[seal.Seq-b.First])
		}
		if seal.Head != claimed {
			return covering{}, refusal(reasonHash, seal.Seq)
		}
		if !newest.found || seal.Seq > newest.seq {
			newest = covering{seal.Seq, seal.Ts, true}
		}
	}
	return newest, nil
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

// orphan counts segments that were written and that no entry names. They stay where they are.
func (s *Service) orphan(ctx context.Context, n int) {
	if n == 0 {
		return
	}
	s.orphans.Add(int64(n))
	logx.Event(ctx, "ingest.segment_orphaned")
	day := s.Clock.Now().UTC().Format("2006-01-02")
	var count int64
	for range n {
		var err error
		if count, err = s.Cache.Incr(ctx, cache.Key("vor", "orphans", day), 48*time.Hour); err != nil {
			return
		}
	}
	if count >= orphansADay && s.Alerts != nil {
		if s.Alerts.Raise(ctx, OrphanedAlert, map[string]any{"day": day, "count": count}) != nil {
			logx.Event(ctx, "ingest.alert_not_raised")
		}
	}
}

// Orphans is how many segments this copy wrote that no entry names, since its start.
func (s *Service) Orphans() float64 { return float64(s.orphans.Load()) }

// written is what a batch wrote for the ledger: the segments under seg/ and their entries.
type written struct {
	// from is the held head that it was written for.
	from    end
	entries []record.Value
	// copied are the waiting segments whose records it wrote anew.
	copied []segment.Waited
}

func segmentEntry(is domain.Sender, stream string, c segment.Content, w segment.Written, seal covering, at time.Time) record.Value {
	members := []record.Member{text("kind", ledger.KindSegment), text("device_id", is.DeviceID), text("stream", stream),
		record.Field("first", record.WholeValue(c.First)), record.Field("last", record.WholeValue(c.Last)),
		text("head", c.Head.String()), text("object", w.Object), text("object_hash", w.ObjectHash),
		text("plain_hash", w.PlainHash), text("key", w.Key),
		record.Field("seal_seq", record.WholeValue(seal.seq)), record.Field("seal_ts", record.WholeValue(seal.ts))}
	if time.UnixMicro(seal.ts).Sub(at) > aheadBy {
		members = append(members, record.Field("ahead", record.BoolValue(true)))
	}
	if is.Class != domain.DefaultClass {
		members = append(members, text("class", is.Class))
	}
	return record.ObjectValue(members...)
}

// hold writes what a seal covers as segments under seg/: the records of the waiting segments anew, in their order, and
// then the records of the batch up to the seal. An entry never names an object under wait/. The seals stand in the last
// segment. What it wrote is in out, also after an error.
func (s *Service) hold(ctx context.Context, is domain.Sender, stream segment.Stream, b Batch, seal covering,
	path []segment.Waited, prev, sealHash record.Hash, out *written) error {
	at, cur, cut := s.Clock.Now(), out.from, seal.seq-b.First+1
	write := func(c segment.Content) error {
		w, err := s.Segments.Write(ctx, segment.Held, stream, at, c)
		if errors.Is(err, segment.ErrDamaged) || errors.Is(err, segment.ErrKeyGone) {
			return err // the key of the stream is not what it was: waiting does not help
		}
		if err != nil {
			return s.away(ctx, err)
		}
		out.entries = append(out.entries, segmentEntry(is, b.Stream, c, w, seal, at))
		return nil
	}
	for i, w := range path {
		c, ok, err := s.opened(ctx, stream, b.RecordSchema, w)
		if err != nil {
			return s.away(ctx, err)
		}
		if !ok || c.First != cur.seq+1 || c.Prev != cur.hash {
			return errGone
		}
		c.Seals = nil
		if cut == 0 && i == len(path)-1 {
			c.Seals = b.Seals
		}
		if err := write(c); err != nil {
			return err
		}
		out.copied, cur = append(out.copied, w), end{c.Last, c.Head}
	}
	if cut == 0 {
		return nil
	}
	return write(segment.Content{RecordSchema: b.RecordSchema, First: b.First, Last: seal.seq, Prev: prev, Head: sealHash,
		Records: b.Records[:cut], Seals: b.Seals})
}

// Take holds a batch. It checks every record and seal. The records up to the newest seal become a segment with an entry
// in the ledger, together with the records that waited for that seal, and the one receipt covers all of them. The records
// behind that seal, and a batch without a seal, wait: they have no receipt. After any error nothing of the batch is
// entered.
func (s *Service) Take(ctx context.Context, by caller, b Batch) (Taken, error) {
	var (
		prev, last      record.Hash
		wrote           *written
		tailed, entered bool
	)
	defer func() {
		if wrote != nil && !entered {
			// The segments are in the store, and no entry names them. They are never entered later and never removed.
			s.orphan(ctx, len(wrote.entries))
		}
	}()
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
		seal, err := sealed(b, keys, prev)
		if err != nil {
			return Taken{}, err
		}
		held, err := s.head(ctx, is, b.Stream)
		if err != nil {
			return Taken{}, err
		}
		if b.First <= held.seq {
			// Records that are held already are answered by a later version.
			return Taken{}, errs.New("store_unavailable", map[string]any{"store": "repeats", "retry_after": storeRetry})
		}
		stream, from := segment.Stream{Owner: is.Owner, Device: is.DeviceID, ID: b.Stream}, end{b.First - 1, prev}
		waits, err := s.Segments.Waiting(ctx, is.DeviceID)
		if err != nil {
			return Taken{}, s.away(ctx, err)
		}
		mine := above(waits[b.Stream], held.seq)
		var others int64
		count := 0
		for id, all := range waits {
			if id != b.Stream {
				others, count = others+bytesOf(all), count+len(all)
			}
		}
		switch {
		case b.First > reach(mine, held.seq)+1:
			return Taken{}, gap(held, mine)
		case from.seq == held.seq && prev != held.hash:
			return Taken{}, refusal(reasonLink, b.First)
		}
		if !seal.found || seal.seq <= held.seq {
			// No seal covers a record that is not held: the whole batch waits.
			if err := s.follows(ctx, stream, b.RecordSchema, held, mine, from); err != nil {
				return Taken{}, err
			}
			all := segment.Content{RecordSchema: b.RecordSchema, First: b.First, Last: b.Last(), Prev: prev, Head: last, Records: b.Records}
			if err := s.shelve(ctx, stream, all, mine, others, count); err != nil {
				return Taken{}, err
			}
			s.back(ctx)
			return Taken{Stream: b.Stream, Waiting: len(b.Records), Seq: held.seq, Hash: held.hash, Block: held.block}, nil
		}
		path, ok, err := s.way(ctx, stream, b.RecordSchema, held, mine, from)
		if err != nil {
			return Taken{}, s.away(ctx, err)
		}
		if !ok {
			return Taken{}, gap(held, mine)
		}
		if s.Between != nil {
			s.Between("found")
		}
		cut, sealHash := seal.seq-b.First+1, prev
		if cut > 0 {
			sealHash = record.HashOf(b.Records[cut-1])
		}
		if int(cut) < len(b.Records) && !tailed {
			// The records behind the seal wait. The waiting segments that this batch brings in no longer count.
			rest := slices.DeleteFunc(slices.Clone(mine), func(w segment.Waited) bool { return slices.Contains(path, w) })
			tail := segment.Content{RecordSchema: b.RecordSchema, First: seal.seq + 1, Last: b.Last(), Prev: sealHash, Head: last, Records: b.Records[cut:]}
			if err := s.shelve(ctx, stream, tail, rest, others, count); err != nil {
				return Taken{}, err
			}
			tailed = true
		}
		if wrote != nil && wrote.from != (end{held.seq, held.hash}) {
			// The head moved since the segments were written: they are for a stretch that no longer begins there.
			s.orphan(ctx, len(wrote.entries))
			wrote = nil
		}
		if wrote == nil {
			wrote = &written{from: end{held.seq, held.hash}}
			err := s.hold(ctx, is, stream, b, seal, path, prev, sealHash, wrote)
			if errors.Is(err, errGone) {
				// The remover was here between the two reads. What was written so far is for nothing, and the batch is
				// judged again with what waits now.
				s.orphan(ctx, len(wrote.entries))
				wrote = nil
				continue
			}
			if err != nil {
				return Taken{}, err
			}
		}
		if s.Between != nil {
			s.Between("copied")
		}
		receipt, err := s.appendAll(ctx, wrote.entries...)
		if errors.Is(err, ledger.ErrDropped) {
			continue // another copy was first, or the sender changed: the batch is judged again from the start
		}
		if err != nil {
			return Taken{}, err
		}
		entered = true
		// The block was read back. Only now do the waiting segments go: until here a reader could need them.
		for _, w := range wrote.copied {
			if s.Segments.Remove(ctx, w.Object) != nil {
				logx.Event(ctx, "ingest.waiting_not_removed", logx.ErrorKind("store"))
			}
		}
		s.back(ctx)
		return Taken{Stream: b.Stream, Accepted: int(cut), Waiting: len(b.Records) - int(cut), Seq: seal.seq, Hash: sealHash,
			Block: receipt.Block, Receipt: receipt}, nil
	}
	return Taken{}, errs.New("store_unavailable", map[string]any{"store": "ledger", "retry_after": storeRetry})
}

func (s *Service) appendAll(ctx context.Context, entries ...record.Value) (*ledger.Receipt, error) {
	ctx, cancel := context.WithTimeout(ctx, actFor)
	defer cancel()
	return s.Chain.Append(ctx, entries...)
}

// counters of the service. They are in a type of their own so that a Service can still be made as a literal.
type counters struct {
	orphans  atomic.Int64
	aged     atomic.Int64 // waiting segments that were removed for their age
	refusing atomic.Int64 // since when batches are refused because a store is away, in nanoseconds, or 0
}
