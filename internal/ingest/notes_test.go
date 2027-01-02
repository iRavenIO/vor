package ingest

import (
	"bytes"
	"context"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/note"
	"github.com/stretchr/testify/require"
)

// notedRows are the table of the notes.
type notedRows struct {
	mu      sync.Mutex
	applied int64
	rows    map[string]domain.Note
	emptied int
}

func (n *notedRows) Applied(context.Context) (int64, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.applied, nil
}

func (n *notedRows) Apply(_ context.Context, from, to int64, found []domain.Note) (bool, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.applied != from {
		return false, nil
	}
	if n.rows == nil {
		n.rows = map[string]domain.Note{}
	}
	for _, is := range found {
		row, there := n.rows[is.ID]
		if is.Block > 0 && !there {
			row = is
		}
		if is.EndBlock > 0 && row.Block > 0 && row.EndBlock == 0 {
			row.EndBlock, row.Ended = is.EndBlock, is.Ended
		}
		if row.Block > 0 {
			n.rows[is.ID] = row
		}
	}
	n.applied = to
	return true, nil
}

func (n *notedRows) those(limit int, fits func(is domain.Note) bool) (out []domain.Note, _ error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, id := range slices.Sorted(maps.Keys(n.rows)) {
		if fits(n.rows[id]) && len(out) < limit {
			out = append(out, n.rows[id])
		}
	}
	return out, nil
}

func (n *notedRows) One(_ context.Context, id string) (domain.Note, bool, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	is, ok := n.rows[id]
	return is, ok, nil
}

func (n *notedRows) Open(_ context.Context, limit int) ([]domain.Note, error) {
	return n.those(limit, func(is domain.Note) bool { return is.EndBlock > 0 && is.Removed.IsZero() })
}

func (n *notedRows) Old(_ context.Context, before time.Time, limit int) ([]domain.Note, error) {
	return n.those(limit, func(is domain.Note) bool { return is.EndBlock == 0 && is.At.Before(before) })
}

func (n *notedRows) Standing(_ context.Context, ids []string) (map[string]bool, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := map[string]bool{}
	for _, id := range ids {
		if is, ok := n.rows[id]; ok && is.EndBlock == 0 {
			out[id] = true
		}
	}
	return out, nil
}

func (n *notedRows) Removed(_ context.Context, id string, at time.Time) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	is := n.rows[id]
	is.Removed = at.UTC()
	n.rows[id] = is
	return nil
}

func (n *notedRows) Empty(context.Context) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.applied, n.rows = 0, nil
	n.emptied++
	return nil
}

// noted retires a sender with a reason, and gives the id of the note.
func (w *world) noted(t *testing.T, c *copyOf, n byte, reason string) string {
	t.Helper()
	is := w.enrol(c, anna, n)
	before := w.store.names("note/")
	_, err := c.Retire(t.Context(), ben, is.ID, reason)
	require.NoError(t, err)
	for _, name := range w.store.names("note/") {
		if !slices.Contains(before, name) {
			return note.IDOf(name)
		}
	}
	t.Fatal("no note")
	return ""
}

// noteStones gives the tombstones of notes that the ledger has.
func (w *world) noteStones(t *testing.T) (out []record.Value) {
	t.Helper()
	require.NoError(t, w.reader().Blocks(t.Context(), 0, func(b *ledger.Block) error {
		for _, e := range b.Entries {
			if endedNote(e) != "" {
				out = append(out, e.Value)
			}
		}
		return nil
	}))
	return out
}

func TestRemoveNote(t *testing.T) {
	w := newWorld(t)
	c, ctx := w.copy(), t.Context()
	id := w.noted(t, c, 1, "She left the company.")
	_, err := c.RemoveNote(ctx, ben, "vnt_0")
	require.Equal(t, "note_not_found", codeOf(err))
	_, err = c.RemoveNote(ctx, ben, "vnt_01kdhs8c4e2v7m9qxw3tzr5b6n")
	require.Equal(t, "note_not_found", codeOf(err))

	// The store says that it removed the object and did not: the removal has only begun.
	w.store.keep = "note/"
	got, err := c.RemoveNote(ctx, ben, id)
	require.NoError(t, err)
	require.Equal(t, domain.DeletionBegun, got.State)
	require.NoError(t, c.Kept.Keep(ctx))
	require.Len(t, w.store.names("note/"), 1)
	w.store.keep = ""
	require.NoError(t, c.Kept.Keep(ctx))
	require.Empty(t, w.store.names("note/"))
	again, err := c.RemoveNote(ctx, ben, id)
	require.NoError(t, err)
	require.Equal(t, [2]any{domain.DeletionRemoved, got.EndBlock}, [2]any{again.State, again.EndBlock})
	w.clock.Add(35 * 24 * time.Hour)
	again, err = c.RemoveNote(ctx, ben, id)
	require.NoError(t, err)
	require.Equal(t, domain.DeletionComplete, again.State)

	stones := w.noteStones(t)
	require.Len(t, stones, 1)
	line, err := stones[0].Canonical()
	require.NoError(t, err)
	require.Regexp(t, `^\{"by":\{"kind":"person","ref":"[^"]+"\},"cause":"request","kind":"tombstone","note":"`+id+`"\}$`, string(line))
	report := w.verified()
	require.Equal(t, 0, report.Exit(), report.Verdict())
	require.Contains(t, strings.Join(report.Said, "\n"), "a tombstone ends the note "+id+" (request), by")
}

// Of two copies at once one writes the tombstone, and both answer with it.
func TestRemoveNote_TwoCopies(t *testing.T) {
	w := newWorld(t)
	c := w.copy()
	id := w.noted(t, c, 1, "She left the company.")
	second := w.copy()
	var both sync.WaitGroup
	got, errs := make([]RemovedNote, 2), make([]error, 2)
	for i, one := range []*copyOf{c, second} {
		both.Go(func() { got[i], errs[i] = one.RemoveNote(t.Context(), ben, id) })
	}
	both.Wait()
	require.NoError(t, errs[0])
	require.NoError(t, errs[1])
	require.Equal(t, got[0].EndBlock, got[1].EndBlock)
	require.Len(t, w.noteStones(t), 1)
}

// A hold over everything keeps the notes too. A hold over one stream does not.
func TestRemoveNote_AHold(t *testing.T) {
	w := newWorld(t)
	c, ctx := w.copy(), t.Context()
	w.keepNotes = 1
	id, other := w.noted(t, c, 1, "one"), w.noted(t, c, 2, "two")
	c.write(t, text("kind", kindHold), text("id", "vh_all"), text("scope", domain.HoldTenant))
	_, err := c.RemoveNote(ctx, ben, id)
	require.Equal(t, "held", codeOf(err))
	w.clock.Add(25 * time.Hour)
	require.NoError(t, c.Kept.Keep(ctx))
	require.Len(t, w.store.names("note/"), 2)
	c.write(t, text("kind", kindRelease), text("hold", "vh_all"))
	c.write(t, holdOn("vh_one", device(1), runA)...)
	_, err = c.RemoveNote(ctx, ben, id)
	require.NoError(t, err)
	require.NoError(t, c.Kept.Keep(ctx))
	require.Empty(t, w.store.names("note/"), other)
}

func TestNotes_ByAge(t *testing.T) {
	w := newWorld(t)
	c, ctx := w.copy(), t.Context()
	first := w.noted(t, c, 1, "one")
	w.clock.Add(10 * 24 * time.Hour)
	second := w.noted(t, c, 2, "two")
	w.clock.Add(25 * time.Hour)
	require.NoError(t, c.Kept.Keep(ctx))
	require.Len(t, w.store.names("note/"), 2, "0 keeps them")
	w.keepNotes = 10
	require.NoError(t, c.Kept.Keep(ctx))
	require.Equal(t, []string{note.Key(second)}, w.store.names("note/"))
	require.NoError(t, w.copy().Kept.Keep(ctx))
	stones := w.noteStones(t)
	require.Len(t, stones, 1)
	line, err := stones[0].Canonical()
	require.NoError(t, err)
	require.Equal(t, `{"by":{"kind":"system"},"cause":"retention","kind":"tombstone","note":"`+first+`"}`, string(line))
}

// An object that no entry names goes after a day. One that the ledger names stays, whatever the table says.
func TestNotes_Strays(t *testing.T) {
	var log bytes.Buffer
	logx.Setup(&log, "vor", true)
	t.Cleanup(func() { logx.Setup(os.Stdout, "", false) })
	w := newWorld(t)
	c, ctx := w.copy(), t.Context()
	named := w.noted(t, c, 1, "one")
	gone := w.noted(t, c, 2, "two")
	back := w.store.objects[note.Key(gone)]
	_, err := c.RemoveNote(ctx, ben, gone)
	require.NoError(t, err)
	stray, err := c.Notes.Put(ctx, "vp_one", "nobody names it")
	require.NoError(t, err)
	secret, err := (&note.Reader{Objects: w.store, Opener: noSeal{}, Tenant: "tnt_one"}).Read(ctx, stray.ID)
	require.NoError(t, err)
	require.Equal(t, "nobody names it", secret.Text)
	// A copy of the store brought a removed note back.
	_, err = w.store.PutIfAbsent(ctx, note.Key(gone), bytes.NewReader(back), 0)
	require.NoError(t, err)
	require.NoError(t, c.Kept.Keep(ctx))
	require.Len(t, w.store.names("note/"), 3, "they are too young")

	w.clock.Add(25 * time.Hour)
	delete(w.noteRows.rows, named)
	require.NoError(t, c.Kept.Keep(ctx))
	require.Equal(t, []string{note.Key(named)}, w.store.names("note/"), stray.ID)
	require.Equal(t, 1, w.noteRows.emptied)
	_, found, _ := w.noteRows.One(ctx, named)
	require.True(t, found, "the table is made again")
	c.stop()
	require.Contains(t, log.String(), "notes.stray_removed")
	require.Contains(t, log.String(), "notes.table_differs")
	for _, private := range []string{"nobody names it", secret.Said, stray.ID, named} {
		require.NotContains(t, log.String(), private)
	}
}

// A tombstone that no act looked at first is not written, and a note ends once.
func TestNotes_Judge(t *testing.T) {
	k := &NoteKeeper{Clock: testkit.Clock(start)}
	const id = "vnt_01kdhs8c4e2v7m9qxw3tzr5b6n"
	stone := noteStone(id, domain.CauseRequest, record.ObjectValue(text("kind", "system")))
	one := []ledger.Entry{entryOf(t, stone)}
	require.ErrorIs(t, k.Judge([][]ledger.Entry{one})[0], errMoved)
	k.watch(id)
	out := k.Judge([][]ledger.Entry{one, one})
	require.NoError(t, out[0])
	require.ErrorIs(t, out[1], errMoved)
	require.ErrorIs(t, k.Judge([][]ledger.Entry{append(slices.Clone(one), one...)})[0], errMoved)
	k.Seen(blockOf(t, 1, stone))
	require.ErrorIs(t, k.Judge([][]ledger.Entry{one})[0], errMoved)
	k.unwatch(id)
	require.Empty(t, k.watched)
	require.Empty(t, k.ended)
}

// A store that lost the newest blocks no longer names their notes. Nothing is removed then.
func TestNotes_StraysOfAShorterLedger(t *testing.T) {
	w := newWorld(t)
	c, ctx := w.copy(), t.Context()
	id := w.noted(t, c, 1, "one")
	require.NoError(t, c.Kept.Keep(ctx))
	c.stop()
	row, _, _ := w.noteRows.One(ctx, id)
	for n := row.Block; w.store.objects[ledger.Key(n)] != nil; n++ {
		delete(w.store.objects, ledger.Key(n))
	}
	delete(w.noteRows.rows, id)
	w.clock.Add(25 * time.Hour)
	require.ErrorIs(t, c.Kept.strays(ctx), ledger.ErrBehind)
	require.Equal(t, []string{note.Key(id)}, w.store.names("note/"))
}

// A tombstone that names neither a stream nor a note is not written.
func TestNotes_ATombstoneOfNothing(t *testing.T) {
	w := newWorld(t)
	c := w.copy()
	w.enrol(c, anna, 1)
	_, err := c.people.l.Append(t.Context(), record.ObjectValue(text("kind", ledger.KindTombstone), text("cause", "request"),
		record.Field("by", record.ObjectValue(text("kind", "system")))))
	require.ErrorIs(t, err, errMoved)
}
