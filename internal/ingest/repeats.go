package ingest

import (
	"bytes"
	"context"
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
	// ForkedAlert is raised when a sender showed a second history for a place that is held. Nothing ends it.
	ForkedAlert = "vor.sender.forked"
	// RefusedAlert is raised when batches of one stream were refused refusalsADay times in a day.
	RefusedAlert = "vor.sender.refused"
	refusalsADay = 3
)

func init() {
	errs.Register("stream_fork", 409, "The sender showed another record for a place of the stream that is held. The stream takes nothing more.")
}

// noIndex is the answer when the index cannot say what is held. It is never "held already": a sender that comes back with
// another history must not be told that its history is held.
func noIndex() error {
	return errs.New("store_unavailable", map[string]any{"store": "index", "retry_after": storeRetry})
}

// against holds what a batch says of the places at or below the held head against what is held: each record, and the
// place before the batch, whose hash the first record names. The head is held against the ledger, every place below it
// against the index, by the first 16 bytes of the hash. It gives the first place where the batch says something else, and
// what it says there; 0 when there is none.
func (s *Service) against(ctx context.Context, b Batch, prev record.Hash, held head) (differs int64, seen record.Hash, err error) {
	from, upto := max(b.First-1, 1), min(b.Last(), held.seq)
	var hashes map[int64][16]byte
	if from < held.seq {
		if s.Index == nil {
			return 0, seen, noIndex()
		}
		var reached int64
		hashes, reached, err = s.Index.Held(ctx, b.Device, b.Stream, from, upto)
		if err != nil {
			logx.Event(ctx, "ingest.index_away", logx.ErrorKind("index"))
			return 0, seen, noIndex()
		}
		if reached < held.block {
			return 0, seen, noIndex()
		}
	}
	for at := from; at <= upto; at++ {
		said := prev
		if at >= b.First {
			said = record.HashOf(b.Records[at-b.First])
		}
		if at == held.seq {
			if said != held.hash {
				return at, said, nil
			}
			continue
		}
		is, ok := hashes[at]
		if !ok {
			// The index has the block and not the record: its segment did not open.
			return 0, seen, noIndex()
		}
		if !bytes.Equal(said[:len(is)], is[:]) {
			return at, said, nil
		}
	}
	return 0, seen, nil
}

// heldAt gives the hash of a held record. That of the head is known. Another one is read from its segment: the index says
// only where the segment is, the entry is read from the ledger, and the object opens with the key that the entry names.
func (s *Service) heldAt(ctx context.Context, is domain.Sender, stream string, seq int64, held head) (record.Hash, error) {
	if seq == held.seq {
		return held.hash, nil
	}
	if s.Index == nil {
		return record.Hash{}, noIndex()
	}
	block, object, found, err := s.Index.Covering(ctx, is.DeviceID, stream, seq)
	if err != nil || !found || block < 1 {
		return record.Hash{}, noIndex()
	}
	b, err := s.Registry.heads.chain.Block(ctx, block)
	if err != nil {
		return record.Hash{}, errs.New("store_unavailable", map[string]any{"store": "ledger", "retry_after": storeRetry})
	}
	for _, e := range b.Entries {
		id, stretch := stretchOf(e)
		named, _ := e.Value.Get("object").Text()
		if e.Kind != ledger.KindSegment || !stretch.ok || id != (streamID{is.DeviceID, stream}) || named != object ||
			seq < stretch.first || seq > stretch.last {
			continue
		}
		key, _ := e.Value.Get("key").Text()
		c, err := s.Segments.Read(ctx, segment.Stream{Owner: is.Owner, Device: is.DeviceID, ID: stream}, object, key)
		if err != nil {
			return record.Hash{}, s.away(ctx, err)
		}
		if seq < c.First || seq > c.Last {
			break
		}
		return record.HashOf(c.Records[seq-c.First]), nil
	}
	// The index names a segment that the ledger does not have there.
	return record.Hash{}, noIndex()
}

// fork enters that the sender showed another record for a held place. What it showed is kept: the records from that place
// up to the one that the seal covers, and the seal, which together prove that the sender itself says so. The held history
// stays as it is.
func (s *Service) fork(ctx context.Context, is domain.Sender, b Batch, prev record.Hash, seal covering, at int64, held, seen record.Hash) error {
	first := max(at, b.First)
	last := max(seal.seq, first)
	before := prev
	if first > b.First {
		before = record.HashOf(b.Records[first-1-b.First])
	}
	shown := segment.Content{RecordSchema: b.RecordSchema, First: first, Last: last, Prev: before, Head: record.HashOf(b.Records[last-b.First]),
		Records: b.Records[first-b.First : last-b.First+1], Seals: [][]byte{seal.line}}
	object, err := s.Segments.WriteFork(ctx, segment.Stream{Owner: is.Owner, Device: is.DeviceID, ID: b.Stream}, s.Clock.Now(), at, seen, shown)
	if err != nil {
		return s.away(ctx, err)
	}
	entries := []record.Value{record.ObjectValue(text("kind", ledger.KindFork), text("device_id", is.DeviceID), text("stream", b.Stream),
		record.Field("seq", record.WholeValue(at)), text("held", held.String()), text("seen", seen.String()), text("object", object))}
	if is.State == domain.SenderActive {
		entries = append(entries, entry(actForked, is.ID, is.DeviceID, record.ObjectValue(text("kind", "system"))))
	}
	defer s.Registry.Under(is.KeyIDs(), object)()
	if _, err := s.appendAll(ctx, entries...); err != nil {
		return err
	}
	// The event of the sender goes out now, and not with its next request. The fork stands in the ledger whatever comes of
	// this: the pass of the senders tells it later.
	if _, err := s.current(ctx); err != nil || s.Registry.Keep(ctx) != nil {
		logx.Event(ctx, "ingest.fork_not_told")
	}
	if s.Alerts != nil {
		if s.Alerts.Raise(ctx, ForkedAlert, map[string]any{"sender_id": is.ID, "device_id": is.DeviceID, "stream": b.Stream, "seq": at}) != nil {
			logx.Event(ctx, "ingest.alert_not_told")
		}
	}
	return nil
}

// receiptOf gives the receipt of the block that holds the head of a stream, for the entries of that stream.
func (s *Service) receiptOf(ctx context.Context, id streamID, held head) (*ledger.Receipt, error) {
	b, err := s.Registry.heads.chain.Block(ctx, held.block)
	if err != nil {
		return nil, errs.New("store_unavailable", map[string]any{"store": "ledger", "retry_after": storeRetry})
	}
	return b.ReceiptOf(func(e ledger.Entry) bool {
		of, _ := stretchOf(e)
		return e.Kind == ledger.KindSegment && of == id
	}), nil
}

// refused counts a refused batch of a stream, and raises the alert at the third in a day: the sender stopped sending the
// stream, and a person must look.
func (s *Service) refused(ctx context.Context, b Batch) {
	n, err := s.Cache.Incr(ctx, cache.Key("vor", "refused", b.Device, b.Stream), 24*time.Hour)
	if err != nil {
		logx.Event(ctx, "ingest.refusal_not_counted", logx.ErrorKind("cache"))
		return
	}
	if n >= refusalsADay && s.Alerts != nil {
		if s.Alerts.Raise(ctx, RefusedAlert, map[string]any{"device_id": b.Device, "stream": b.Stream}) != nil {
			logx.Event(ctx, "ingest.alert_not_told")
		}
	}
}
