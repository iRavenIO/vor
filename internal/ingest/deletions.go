package ingest

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/note"
	"github.com/iRavenIO/vor/internal/segment"
)

const (
	// removeEvery is the time between two tries to destroy what a tombstone ends.
	removeEvery = time.Minute
	// removeMost is how many tombstones one try goes over.
	removeMost = 200
	// deletedEvent is told once for each tombstone. It holds ids only.
	deletedEvent = "odin.vor.stream.deleted"
)

// Remains is what the ledger still holds of a stream after its deletion. Nothing of it can be taken out of the chain.
var Remains = []string{"device_id", "stream", "counts", "hashes", "times"}

// DeletionRows are the table of the tombstones. *store.Deletions is one.
type DeletionRows interface {
	Applied(ctx context.Context) (int64, error)
	Apply(ctx context.Context, from, n int64, found []domain.Deletion) (bool, error)
	Of(ctx context.Context, device, stream string) ([]domain.Deletion, error)
	Open(ctx context.Context, limit int) ([]domain.Deletion, error)
	Removed(ctx context.Context, id string, at time.Time) error
}

// Keys destroys the data keys of a stream and what waits of it. *segment.Store is one.
type Keys interface {
	Keys(ctx context.Context, s segment.Stream) ([]string, error)
	RemoveKeys(ctx context.Context, s segment.Stream, names []string) (bool, error)
	RemoveStream(ctx context.Context, s segment.Stream) error
	Drop(s segment.Stream)
}

// TakenOut are the exports of a stream whose files are still there.
type TakenOut interface {
	OfStream(ctx context.Context, device, stream string) ([]domain.Export, error)
	// Naming gives those that say who people are.
	Naming(ctx context.Context) ([]domain.Export, error)
	Removed(ctx context.Context, id string) error
}

// Remover removes an object of the working area. *blob.Store is one.
type Remover interface {
	Delete(ctx context.Context, key string) error
}

// Range is what a tombstone ends. Whole says that nothing of the stream is left, and else Keys are the data keys of the
// ended records, as their segment entries name them.
type Range struct {
	Stream segment.Stream
	Whole  bool
	Keys   []string
}

// Deleter finishes what a tombstone begins: it keeps a row for each tombstone of the ledger, destroys the data keys, and
// removes what else holds content of the stream. All its members are needed.
type Deleter struct {
	Rows  DeletionRows
	Chain Chain
	// Range gives what a tombstone ends. *Service has it.
	Range   func(ctx context.Context, row domain.Deletion) (Range, error)
	Keys    Keys
	Exports TakenOut
	Files   Remover
	Events  Events
	Clock   clock.Clock
	// KeepDays is how long a copy of the store is kept, and so how long a destroyed key can still be in one.
	KeepDays func() int64

	applying sync.Mutex
	kick     chan struct{}
	once     sync.Once
}

func (d *Deleter) wake() chan struct{} {
	d.once.Do(func() { d.kick = make(chan struct{}, 1) })
	return d.kick
}

// Seen is called with every block that this copy reads. A data key that is open in memory is forgotten at once, and the
// rest is done by Keep: a table that is away does not hold the ledger up.
func (d *Deleter) Seen(b *ledger.Block) {
	found := false
	for _, e := range b.Entries {
		if e.Kind != ledger.KindTombstone {
			continue
		}
		device, _ := e.Value.Get("device_id").Text()
		stream, _ := e.Value.Get("stream").Text()
		if stream == "" {
			continue // a tombstone of a person names no stream
		}
		d.Keys.Drop(segment.Stream{Device: device, ID: stream})
		found = true
	}
	if found {
		select {
		case d.wake() <- struct{}{}:
		default:
		}
	}
}

// Run keeps the deletions until ctx ends: after each tombstone, and each minute.
func (d *Deleter) Run(ctx context.Context) {
	for {
		if err := d.Keep(ctx); err != nil && ctx.Err() == nil {
			logx.Event(ctx, "deletions.not_kept")
		}
		select {
		case <-ctx.Done():
			return
		case <-d.wake():
		case <-time.After(removeEvery):
		}
	}
}

// tombstones gives the tombstones of a block as rows.
func tombstones(b *ledger.Block) []domain.Deletion {
	var out []domain.Deletion
	for i, e := range b.Entries {
		if e.Kind != ledger.KindTombstone {
			continue
		}
		text := func(v record.Value, name string) string { t, _ := v.Get(name).Text(); return t }
		id, s := stretchOf(e)
		if !s.ok || id.stream == "" {
			continue
		}
		out = append(out, domain.Deletion{ID: entryID("vdl", b.N, i, e), Device: id.device, Stream: id.stream, First: s.first, Last: s.last,
			Cause: text(e.Value, "cause"), Said: text(e.Value, "said"), Note: text(e.Value, "note"), By: text(e.Value.Get("by"), "ref"),
			Block: b.N, Place: i, At: b.Time()})
	}
	return out
}

// apply brings the table up to the newest block. A row that the table lost comes back from the ledger.
func (d *Deleter) apply(ctx context.Context) error {
	for range tries {
		from, err := d.Rows.Applied(ctx)
		if err != nil {
			return unavailable(err)
		}
		last := from
		var found []domain.Deletion
		err = d.Chain.Blocks(ctx, from, func(b *ledger.Block) error {
			found, last = append(found, tombstones(b)...), b.N
			return nil
		})
		// What was read before a fault counts: a tombstone must not wait for a block that does not open.
		if last == from {
			return err
		}
		ok, applyErr := d.Rows.Apply(ctx, from, last, found)
		if applyErr != nil {
			return unavailable(applyErr)
		}
		if ok {
			return err
		}
	}
	return unavailable(errMoved)
}

// Keep brings the table up to the ledger and then destroys what the open tombstones end. It is safe to call at any time
// and from several copies.
func (d *Deleter) Keep(ctx context.Context) error {
	d.applying.Lock()
	defer d.applying.Unlock()
	if err := d.apply(ctx); err != nil {
		return err
	}
	open, err := d.Rows.Open(ctx, removeMost)
	if err != nil {
		return unavailable(err)
	}
	var first error
	for _, row := range open {
		if err := d.remove(ctx, row); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// remove destroys the data keys of a tombstone and removes what else holds content of its stream. Only when a read finds
// no key is the row marked, and only then is the event told.
func (d *Deleter) remove(ctx context.Context, row domain.Deletion) error {
	is, err := d.Range(ctx, row)
	if err != nil {
		return err
	}
	s, names := is.Stream, is.Keys
	d.Keys.Drop(s)
	if is.Whole {
		// Every key of the stream goes, also one that no entry names.
		if names, err = d.Keys.Keys(ctx, s); err != nil {
			return err
		}
	}
	gone, err := d.Keys.RemoveKeys(ctx, s, names)
	if err != nil {
		return err
	}
	if !gone {
		return nil
	}
	if is.Whole {
		// A batch that was on its way when the tombstone came may have left a key that no entry names.
		if names, err = d.Keys.Keys(ctx, s); err != nil || len(names) > 0 {
			return err
		}
		if err := d.Keys.RemoveStream(ctx, s); err != nil {
			return err
		}
	}
	// An export has the ended records too, also when only the first ones ended.
	taken, err := d.Exports.OfStream(ctx, row.Device, row.Stream)
	if err != nil {
		return unavailable(err)
	}
	if err := d.drop(ctx, taken); err != nil {
		return err
	}
	// The id of the event is that of the deletion, so a copy that tells it again tells the same one.
	if err := d.Events.PublishAs(ctx, deletedEvent, "evt_"+strings.TrimPrefix(row.ID, "vdl_"), queue.Actor{}, map[string]any{"deletion_id": row.ID, "device_id": row.Device,
		"stream": row.Stream, "first": row.First, "last": row.Last, "block": row.Block}); err != nil {
		return unavailable(err)
	}
	if err := d.Rows.Removed(ctx, row.ID, d.Clock.Now()); err != nil {
		return unavailable(err)
	}
	return nil
}

// drop removes the files of exports.
func (d *Deleter) drop(ctx context.Context, taken []domain.Export) error {
	for _, x := range taken {
		for _, f := range x.Files {
			if err := d.Files.Delete(ctx, f.Key); err != nil {
				return unavailable(err)
			}
		}
		if err := d.Exports.Removed(ctx, x.ID); err != nil {
			return unavailable(err)
		}
	}
	return nil
}

// Deleted is a deletion as it is shown.
type Deleted struct {
	domain.Deletion
	Sender string
	// State is begun, removed or complete.
	State string
	// CompleteOn is the day after which no copy of the store holds a data key any more. It is zero while a key may still
	// be in the store itself.
	CompleteOn time.Time
}

// through gives the last record of a stream that ended, as the ledger says now.
func (d *Deleter) through(ctx context.Context, h history) (int64, error) {
	if err := d.apply(ctx); err != nil {
		return 0, err
	}
	rows, err := d.Rows.Of(ctx, h.device, h.stream)
	if err != nil {
		return 0, unavailable(err)
	}
	out := h.ended
	for _, row := range rows {
		out = max(out, row.Last)
	}
	return out, nil
}

// shown gives the newest deletion of a stream as it stands now.
func (d *Deleter) shown(ctx context.Context, is domain.Sender, stream string) (Deleted, bool, error) {
	rows, err := d.Rows.Of(ctx, is.DeviceID, stream)
	if err != nil {
		return Deleted{}, false, unavailable(err)
	}
	if len(rows) == 0 {
		return Deleted{}, false, nil
	}
	out := Deleted{Deletion: rows[len(rows)-1], Sender: is.ID, State: domain.DeletionBegun}
	if !out.Removed.IsZero() {
		out.State, out.CompleteOn = domain.DeletionRemoved, out.Removed.Add(time.Duration(d.KeepDays())*24*time.Hour)
		if !d.Clock.Now().Before(out.CompleteOn) {
			out.State = domain.DeletionComplete
		}
	}
	return out, true, nil
}

// Delete ends a stream: the ledger gets a tombstone over all its records, and then the data keys are destroyed. The
// segments stay as bytes that nobody can read. A second deletion of the same stream is the first one again. A hold and
// the floor of a class refuse it, whoever asks.
func (s *Service) Delete(ctx context.Context, by caller, id, stream, reason string) (Deleted, error) {
	out, err := s.end(ctx, by, id, stream, 0, reason)
	if err == nil {
		s.unasked(ctx, id, stream)
	}
	return out, err
}

// EndFirst ends the records 1 to through of a stream and leaves the rest readable. through is the last record of a
// segment, and no later segment has a data key of an earlier one: a key is that of a month. No route calls it: it is for
// the end by age.
func (s *Service) EndFirst(ctx context.Context, by caller, id, stream string, through int64, reason string) (Deleted, error) {
	if through < 1 {
		return Deleted{}, httpx.Invalid("through")
	}
	return s.end(ctx, by, id, stream, through, reason)
}

// end keeps the reason beside the chain and writes the tombstone. through 0 means the whole stream.
func (s *Service) end(ctx context.Context, by caller, id, stream string, through int64, reason string) (Deleted, error) {
	var kept note.Note
	named := false
	out, err := s.tombstone(ctx, by, id, stream, through, domain.CauseRequest, func(refs []string) (note.Note, error) {
		if kept.ID == "" {
			var err error
			// The author is who acts.
			if kept, err = s.Notes.Put(ctx, by.author(refs), reason); err != nil {
				return kept, err
			}
		}
		named = true
		return kept, nil
	}, func() { named = false })
	// A note may go only when no entry can name it: none was sent, or the ledger refused it.
	if kept.ID != "" && !named {
		if err := s.Notes.Drop(context.WithoutCancel(ctx), kept); err != nil {
			logx.Event(ctx, "deletions.note_left")
		}
	}
	return out, err
}

func (s *Service) tombstone(ctx context.Context, by caller, id, stream string, through int64, cause string,
	why func(refs []string) (note.Note, error), dropped func()) (Deleted, error) {
	if stream != segment.Installation && !record.IsRunID(stream) {
		return Deleted{}, errs.New("stream_not_found")
	}
	written := false
	for range tries + 1 {
		is, done, err := s.round(ctx, by, id, stream, through, cause, why)
		if err == nil && !done {
			// Records may have come in between the reading and the tombstone. Then the next round ends them too.
			written = true
			h, err := s.history(ctx, is, stream)
			if err != nil {
				return Deleted{}, err
			}
			done = through > 0 || h.ended >= h.last()
		}
		if done {
			return s.ended(ctx, is, stream)
		}
		// The note stays when an earlier round wrote an entry that names it.
		if errors.Is(err, ledger.ErrDropped) && !written {
			dropped()
		}
		// Another batch or another deletion came in between, and the next round looks at what it left.
		if err != nil && !errors.Is(err, errMoved) {
			return Deleted{}, err
		}
	}
	return Deleted{}, errs.New("version_conflict")
}

// round reads the stream from the ledger and writes one tombstone. done says that there was nothing left to end.
func (s *Service) round(ctx context.Context, by caller, id, stream string, through int64, cause string,
	why func(refs []string) (note.Note, error)) (is domain.Sender, done bool, err error) {
	now, err := s.current(ctx)
	if err != nil {
		return is, false, err
	}
	is, ok := now.senders[id]
	if !ok {
		return is, false, errs.New("sender_not_found")
	}
	if err := s.Rules.Ready(ctx); err != nil {
		return is, false, err
	}
	s.Rules.watch(streamID{is.DeviceID, stream})
	defer s.Rules.forget(streamID{is.DeviceID, stream})
	h, err := s.history(ctx, is, stream)
	if err != nil {
		return is, false, err
	}
	if h.last() == 0 {
		return is, false, errs.New("stream_not_found")
	}
	// A stream that ended for its age alone goes on, so a deletion of all of it still has something to say.
	if h.closed || (through > 0 && h.ended >= through) || (cause == domain.CauseRetention && h.ended >= h.last()) {
		return is, true, nil
	}
	last := through
	if last == 0 {
		last = h.last()
	}
	head, fits := h.ends(last)
	if !fits {
		return is, false, httpx.Invalid("through")
	}
	s.Rules.propose(h)
	return is, false, s.append(ctx, by, func(refs []string) ([]record.Value, error) {
		kept, err := why(refs)
		if err != nil {
			return nil, err
		}
		members := []record.Member{text("kind", ledger.KindTombstone), text("device_id", is.DeviceID), text("stream", stream),
			record.Field("first", record.WholeValue(1)), record.Field("last", record.WholeValue(last)), text("head", head.String()),
			text("cause", cause), record.Field("by", by.by(refs))}
		members = append(members, by.confirmed(refs)...)
		if kept.ID != "" {
			members = append(members, text("said", kept.Said), text("note", kept.ID))
		}
		return []record.Value{record.ObjectValue(members...)}, nil
	})
}

// ended answers for a tombstone that is in the ledger. Its row may be a moment behind, and the keys are destroyed now,
// without a wait for the next minute.
func (s *Service) ended(ctx context.Context, is domain.Sender, stream string) (Deleted, error) {
	if err := s.Deletions.Keep(ctx); err != nil {
		logx.Event(ctx, "deletions.not_kept")
	}
	out, found, err := s.Deletions.shown(ctx, is, stream)
	if err != nil || found {
		return out, err
	}
	return Deleted{}, errNotReady
}

// Range gives what a tombstone ends, from the ledger.
func (s *Service) Range(ctx context.Context, row domain.Deletion) (Range, error) {
	now, err := s.current(ctx)
	if err != nil {
		return Range{}, err
	}
	is, ok := now.device(row.Device)
	if !ok {
		return Range{}, errs.New("sender_not_found")
	}
	h, err := s.history(ctx, is, row.Stream)
	if err != nil {
		return Range{}, err
	}
	out := Range{Stream: segment.Stream{Owner: is.Owner, Device: row.Device, ID: row.Stream}, Whole: h.closed}
	if !out.Whole {
		out.Keys = h.keys(row.Last)
	}
	return out, nil
}

// About gives the blocks that may hold an entry of a stream. An Index can have it: it only spares reading the ledger.
type About interface {
	About(ctx context.Context, device, stream string) ([]int64, error)
}

// history reads every segment and every tombstone of a stream from the ledger. The index says where to look, and counts
// only when the segments found there join from record 1 to the head that the ledger names. Else the whole ledger from the
// enrolment on is read.
func (s *Service) history(ctx context.Context, is domain.Sender, stream string) (history, error) {
	begin := history{device: is.DeviceID, stream: stream, owner: is.Owner}
	// The judge of a tombstone asks where the stream ends, so this copy must know it, with an index or without.
	at, err := s.head(ctx, is, stream)
	if index, ok := s.Index.(About); ok {
		if closed := errs.Is(err, "stream_deleted"); (err == nil || closed) && at.seq > 0 {
			if numbers, err := index.About(ctx, is.DeviceID, stream); err == nil {
				h := begin
				for _, n := range numbers {
					b, err := s.Registry.heads.chain.Block(ctx, n)
					if err != nil {
						h = begin
						break
					}
					h = h.take(b)
				}
				// The tombstone may be in a block that the index has not reached.
				if closed {
					h.ended, h.closed = max(h.ended, at.seq), true
				}
				if h.ended, err = s.Deletions.through(ctx, h); err != nil {
					return begin, err
				}
				if head, ok := h.ends(at.seq); ok && head == at.hash && h.last() == at.seq {
					return h, nil
				}
			}
		}
	}
	h := begin
	err = s.Registry.heads.chain.Blocks(ctx, max(is.Block-1, 0), func(b *ledger.Block) error {
		h = h.take(b)
		return nil
	})
	return h, err
}
