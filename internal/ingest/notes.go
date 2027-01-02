package ingest

import (
	"context"
	"errors"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/note"
)

const (
	// oldMost is how many notes one look ends by age.
	oldMost = 100
	// strayEvery is the time between two looks for objects that no entry names.
	strayEvery = time.Hour
	// strayAfter is how old such an object must be. A note is written at most minutes before its entry.
	strayAfter = 24 * time.Hour
	// strayPage is how many objects are held against the table at once.
	strayPage = 500
)

// NoteRows are the table of the notes. *store.Notes is one.
type NoteRows interface {
	Applied(ctx context.Context) (int64, error)
	Apply(ctx context.Context, from, n int64, found []domain.Note) (bool, error)
	One(ctx context.Context, id string) (domain.Note, bool, error)
	Open(ctx context.Context, limit int) ([]domain.Note, error)
	Old(ctx context.Context, before time.Time, limit int) ([]domain.Note, error)
	Standing(ctx context.Context, ids []string) (map[string]bool, error)
	Removed(ctx context.Context, id string, at time.Time) error
	Empty(ctx context.Context) error
}

// NoteFiles is the working area, where the notes lie.
type NoteFiles interface {
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	List(ctx context.Context, prefix, after string) ([]blob.Object, error)
	Delete(ctx context.Context, key string) error
}

// NoteKeeper keeps a row for each note that the ledger names, ends the notes that are too old, and removes the objects of
// those that ended. All its members are needed.
type NoteKeeper struct {
	Rows   NoteRows
	Chain  Chain
	Files  NoteFiles
	Ledger Appender
	// Ready tells whether the holds are known. *Rules has it.
	Ready func(ctx context.Context) error
	Clock clock.Clock
	// KeepDays is how long a note is kept, or 0. CopyDays is how long a copy of the store is kept.
	KeepDays, CopyDays func() int64

	keeping sync.Mutex
	strayed time.Time
	kick    chan struct{}
	once    sync.Once

	mu sync.Mutex
	// watched counts the acts of this copy that are about to end a note, and ended has those of them that a block ended.
	watched map[string]int
	ended   map[string]bool
}

func (k *NoteKeeper) wake() chan struct{} {
	k.once.Do(func() { k.kick = make(chan struct{}, 1) })
	return k.kick
}

// endedNote gives the note that an entry ends, or "". A tombstone of a stream or of a person names a note as its reason.
func endedNote(e ledger.Entry) string {
	text := func(name string) string { t, _ := e.Value.Get(name).Text(); return t }
	if e.Kind != ledger.KindTombstone || text("device_id") != "" || text("stream") != "" || text("ref") != "" {
		return ""
	}
	return text("note")
}

// notesIn gives what a block says of notes, in its order.
func notesIn(b *ledger.Block) (out []domain.Note) {
	for i, e := range b.Entries {
		if id := endedNote(e); id != "" {
			out = append(out, domain.Note{ID: id, EndBlock: b.N, Ended: b.Time()})
		} else if id, _ := e.Value.Get("note").Text(); ids.Valid(id, "vnt") {
			out = append(out, domain.Note{ID: id, Block: b.N, Place: i, At: b.Time()})
		}
	}
	return out
}

// watch says that an act is about to end a note, until unwatch. It comes before the row is read, so that no tombstone
// falls between the reading and the judge.
func (k *NoteKeeper) watch(id string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.watched == nil {
		k.watched, k.ended = map[string]int{}, map[string]bool{}
	}
	k.watched[id]++
}

func (k *NoteKeeper) unwatch(id string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.watched[id]--; k.watched[id] <= 0 {
		delete(k.watched, id)
		delete(k.ended, id)
	}
}

// Seen is called with every block that this copy reads.
func (k *NoteKeeper) Seen(b *ledger.Block) {
	found := notesIn(b)
	if len(found) == 0 {
		return
	}
	k.mu.Lock()
	for _, is := range found {
		if is.EndBlock > 0 && k.watched[is.ID] > 0 {
			k.ended[is.ID] = true
		}
	}
	k.mu.Unlock()
	select {
	case k.wake() <- struct{}{}:
	default:
	}
}

// Judge refuses a second tombstone of a note, and one that no act of this copy looked at first.
func (k *NoteKeeper) Judge(calls [][]ledger.Entry) []error {
	k.mu.Lock()
	defer k.mu.Unlock()
	out, ended := make([]error, len(calls)), map[string]bool{}
	for i, entries := range calls {
		var here []string
		for _, e := range entries {
			id := endedNote(e)
			if id == "" {
				continue
			}
			if k.watched[id] == 0 || k.ended[id] || ended[id] || slices.Contains(here, id) {
				out[i] = errMoved
				break
			}
			here = append(here, id)
		}
		if out[i] == nil {
			for _, id := range here {
				ended[id] = true
			}
		}
	}
	return out
}

// Run keeps the notes until ctx ends: after each block that names one, and each minute.
func (k *NoteKeeper) Run(ctx context.Context) {
	for {
		if err := k.Keep(ctx); err != nil && ctx.Err() == nil {
			logx.Event(ctx, "notes.not_kept")
		}
		select {
		case <-ctx.Done():
			return
		case <-k.wake():
		case <-time.After(removeEvery):
		}
	}
}

// Keep brings the table up to the ledger, ends the notes that are too old and removes the objects of those that ended. It
// is safe to call at any time and from several copies.
func (k *NoteKeeper) Keep(ctx context.Context) error {
	k.keeping.Lock()
	defer k.keeping.Unlock()
	if err := k.apply(ctx); err != nil {
		return err
	}
	err := errors.Join(k.age(ctx), k.remove(ctx))
	if now := k.Clock.Now(); err == nil && now.Sub(k.strayed) >= strayEvery {
		if err = k.strays(ctx); err == nil {
			k.strayed = now
		}
	}
	return err
}

// apply brings the table up to the newest block. A row that the table lost comes back from the ledger.
func (k *NoteKeeper) apply(ctx context.Context) error {
	for range tries {
		from, err := k.Rows.Applied(ctx)
		if err != nil {
			return unavailable(err)
		}
		last := from
		var found []domain.Note
		err = k.Chain.Blocks(ctx, from, func(b *ledger.Block) error {
			found, last = append(found, notesIn(b)...), b.N
			return nil
		})
		// What was read before a fault counts.
		if last == from {
			return err
		}
		ok, applyErr := k.Rows.Apply(ctx, from, last, found)
		if applyErr != nil {
			return unavailable(applyErr)
		}
		if ok {
			return err
		}
	}
	return unavailable(errMoved)
}

func noteStone(id, cause string, by record.Value) record.Value {
	return record.ObjectValue(text("kind", ledger.KindTombstone), text("note", id), text("cause", cause), record.Field("by", by))
}

// age ends notes that are older than they are kept. While a hold over everything stands it ends none.
func (k *NoteKeeper) age(ctx context.Context) error {
	days := k.KeepDays()
	if days <= 0 {
		return nil
	}
	before := k.Clock.Now().Add(-time.Duration(days) * day)
	old, err := k.Rows.Old(ctx, before, oldMost)
	if err != nil {
		return unavailable(err)
	}
	if len(old) == 0 {
		return nil
	}
	if err := k.Ready(ctx); err != nil {
		return err
	}
	for _, is := range old {
		k.watch(is.ID)
		defer k.unwatch(is.ID)
	}
	// Another copy may have ended them since the rows were read.
	if err := k.apply(ctx); err != nil {
		return err
	}
	if old, err = k.Rows.Old(ctx, before, oldMost); err != nil {
		return unavailable(err)
	}
	var stones []record.Value
	for _, is := range old {
		if k.watches(is.ID) {
			stones = append(stones, noteStone(is.ID, domain.CauseRetention, record.ObjectValue(text("kind", "system"))))
		}
	}
	if len(stones) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, actFor)
	defer cancel()
	if _, err := k.Ledger.Append(ctx, stones...); err != nil {
		if errs.Is(err, "held") || errors.Is(err, errMoved) {
			return nil
		}
		return err
	}
	return k.apply(ctx)
}

func (k *NoteKeeper) watches(id string) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.watched[id] > 0
}

// remove removes the objects of ended notes. Only when a read finds none is the row marked.
func (k *NoteKeeper) remove(ctx context.Context) error {
	open, err := k.Rows.Open(ctx, removeMost)
	if err != nil {
		return unavailable(err)
	}
	var first error
	for _, is := range open {
		gone, err := k.gone(ctx, is.ID)
		if err == nil && gone {
			err = k.Rows.Removed(ctx, is.ID, k.Clock.Now())
		}
		if err != nil && first == nil {
			first = unavailable(err)
		}
	}
	return first
}

func (k *NoteKeeper) gone(ctx context.Context, id string) (bool, error) {
	if err := k.Files.Delete(ctx, note.Key(id)); err != nil {
		return false, err
	}
	body, err := k.Files.Get(ctx, note.Key(id))
	if errs.Is(err, "not_found") {
		return true, nil
	}
	if err == nil {
		_ = body.Close()
	}
	return false, err
}

// strays removes the objects that no entry names: a service stopped between the note and its entry, or a copy of the
// store brought an ended note back. The table only says where to look. What goes is what the whole ledger does not name.
func (k *NoteKeeper) strays(ctx context.Context) error {
	before := k.Clock.Now().Add(-strayAfter)
	suspects := map[string]bool{}
	for after := ""; ; {
		page, err := k.Files.List(ctx, note.Folder, after)
		if err != nil {
			return unavailable(err)
		}
		if len(page) == 0 {
			break
		}
		after = page[len(page)-1].Key
		for some := range slices.Chunk(page, strayPage) {
			var names []string
			for _, o := range some {
				if id := note.IDOf(o.Key); ids.Valid(id, "vnt") && !o.Modified.IsZero() && o.Modified.Before(before) {
					names = append(names, id)
				}
			}
			standing, err := k.Rows.Standing(ctx, names)
			if err != nil {
				return unavailable(err)
			}
			for _, id := range names {
				if !standing[id] {
					suspects[id] = true
				}
			}
		}
	}
	if len(suspects) == 0 {
		return nil
	}
	applied, err := k.Rows.Applied(ctx)
	if err != nil {
		return unavailable(err)
	}
	stands, last := map[string]bool{}, int64(0)
	if err := k.Chain.Blocks(ctx, 0, func(b *ledger.Block) error {
		last = b.N
		for _, is := range notesIn(b) {
			if suspects[is.ID] {
				// Once ended it stays so, whatever names it later.
				before, named := stands[is.ID]
				stands[is.ID] = is.EndBlock == 0 && (before || !named)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if last < applied {
		// Blocks are missing that were there. What they named looks like a stray now, so nothing is removed.
		return ledger.ErrBehind
	}
	lost := false
	for id := range suspects {
		if stands[id] {
			lost = true
			continue
		}
		if err := k.Files.Delete(ctx, note.Key(id)); err != nil {
			return unavailable(err)
		}
		logx.Event(ctx, "notes.stray_removed")
	}
	if lost {
		// The ledger names a note that the table lacks. The table is made again.
		logx.Event(ctx, "notes.table_differs")
		if err := k.Rows.Empty(ctx); err != nil {
			return unavailable(err)
		}
		return k.apply(ctx)
	}
	return nil
}

// RemovedNote is the removal of a note as it is shown.
type RemovedNote struct {
	domain.Note
	// State is begun, removed or complete, as that of a deletion.
	State string
	// CompleteOn is the day after which no copy of the store holds the note any more. It is zero while it is in the store.
	CompleteOn time.Time
}

// RemoveNote ends a note: the ledger gets a tombstone that names it, and then its object is removed. A second removal is
// the first one again. A hold over everything refuses it.
func (s *Service) RemoveNote(ctx context.Context, by caller, id string) (RemovedNote, error) {
	return s.removeNote(ctx, by, id, domain.CauseRequest)
}

func (s *Service) removeNote(ctx context.Context, by caller, id, cause string) (RemovedNote, error) {
	if !ids.Valid(id, "vnt") {
		return RemovedNote{}, errs.New("note_not_found")
	}
	s.Kept.watch(id)
	defer s.Kept.unwatch(id)
	for range tries + 1 {
		if err := s.Ledger.Follow(ctx); err != nil {
			return RemovedNote{}, err
		}
		if err := s.Kept.apply(ctx); err != nil {
			return RemovedNote{}, err
		}
		is, found, err := s.Kept.Rows.One(ctx, id)
		if err != nil {
			return RemovedNote{}, unavailable(err)
		}
		if !found {
			return RemovedNote{}, errs.New("note_not_found")
		}
		if is.EndBlock > 0 {
			return s.Kept.finish(ctx, is)
		}
		if err := s.Rules.Ready(ctx); err != nil {
			return RemovedNote{}, err
		}
		err = s.append(ctx, by, func(refs []string) ([]record.Value, error) {
			return []record.Value{noteStone(id, cause, by.by(refs))}, nil
		})
		// Another act may have ended it. The next round finds that.
		if err != nil && !errors.Is(err, errMoved) {
			return RemovedNote{}, err
		}
	}
	return RemovedNote{}, errs.New("version_conflict")
}

// finish removes the object of an ended note now, without a wait for the next minute, and shows the removal.
func (k *NoteKeeper) finish(ctx context.Context, is domain.Note) (RemovedNote, error) {
	if is.Removed.IsZero() {
		if gone, err := k.gone(ctx, is.ID); err != nil {
			logx.Event(ctx, "notes.not_removed")
		} else if now := k.Clock.Now(); gone {
			if err := k.Rows.Removed(ctx, is.ID, now); err != nil {
				return RemovedNote{}, unavailable(err)
			}
			is.Removed = now.UTC()
		}
	}
	out := RemovedNote{Note: is, State: domain.DeletionBegun}
	if !is.Removed.IsZero() {
		out.State, out.CompleteOn = domain.DeletionRemoved, is.Removed.Add(time.Duration(k.CopyDays())*day)
		if !k.Clock.Now().Before(out.CompleteOn) {
			out.State = domain.DeletionComplete
		}
	}
	return out, nil
}
