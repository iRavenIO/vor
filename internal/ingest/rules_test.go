package ingest

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/segment"
	"github.com/iRavenIO/vor/internal/verify"
	"github.com/stretchr/testify/require"
)

// ruledRows are the tables of the classes and the holds.
type ruledRows struct {
	mu      sync.Mutex
	applied int64
	changes []domain.ClassChange
	holds   []domain.Hold
	down    bool
}

func (r *ruledRows) Load(context.Context) (int64, []domain.ClassChange, []domain.Hold, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.down {
		return 0, nil, nil, errDown
	}
	return r.applied, slices.Clone(r.changes), slices.Clone(r.holds), nil
}

func (r *ruledRows) Apply(_ context.Context, from, n int64, changes []domain.ClassChange, held []domain.Hold,
	released []domain.Release, withdrawn []domain.Withdrawn) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.down {
		return false, errDown
	}
	if r.applied != from {
		return false, nil
	}
	r.changes, r.holds = append(r.changes, changes...), append(r.holds, held...)
	r.holds = slices.DeleteFunc(r.holds, func(h domain.Hold) bool {
		return slices.ContainsFunc(released, func(r domain.Release) bool { return r.Hold == h.ID })
	})
	for _, w := range withdrawn {
		r.changes = slices.DeleteFunc(r.changes, func(c domain.ClassChange) bool { return c.Class == w.Class && c.From == w.From })
	}
	r.applied = n
	return true, nil
}

func (r *ruledRows) Empty(context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.down {
		return errDown
	}
	r.applied, r.changes, r.holds = 0, nil, nil
	return nil
}

// ruleEntry makes an entry of these members, with the state that it has after the rules before it.
func ruleEntry(t *testing.T, before rules, members ...record.Member) (record.Value, rules) {
	t.Helper()
	after := before.clone()
	bare, err := ledger.NewEntry(record.ObjectValue(members...))
	require.NoError(t, err)
	require.NoError(t, after.fold(bare, 1, 0, start.UnixMicro()))
	return record.ObjectValue(append(members, text("state", after.digest()))...), after
}

// write lets a newer version write an entry of these kinds.
func (c *copyOf) write(t *testing.T, members ...record.Member) {
	t.Helper()
	require.NoError(t, c.Ledger.Follow(t.Context()))
	require.NoError(t, c.Rules.Ready(t.Context()))
	v, _ := ruleEntry(t, c.Rules.now, members...)
	_, err := c.people.l.Append(t.Context(), v)
	require.NoError(t, err)
}

func holdOn(id, device, stream string) []record.Member {
	return []record.Member{text("kind", kindHold), text("id", id), text("scope", domain.HoldStream), text("device_id", device), text("stream", stream)}
}

func floorOf(days int64, ground string) []record.Member {
	return []record.Member{text("kind", kindRetention), text("class", domain.DefaultClass), text("ground", ground), record.Field("min_days", record.WholeValue(days))}
}

// verified checks the whole ledger with the program that knows nothing of this package: every state is computed again.
func (w *world) verified() verify.Report {
	w.t.Helper()
	var blocks [][]byte
	w.store.mu.Lock()
	for n := int64(1); w.store.objects[ledger.Key(n)] != nil; n++ {
		blocks = append(blocks, w.store.objects[ledger.Key(n)])
	}
	w.store.mu.Unlock()
	var ids []string
	for _, s := range signers(w.t, 1) {
		ids = append(ids, s.Public().ID())
	}
	report, err := verify.CheckLedger(blocks, ids, nil)
	require.NoError(w.t, err)
	return report
}

func TestDelete_TheFloorOfAClass(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	run, _ := w.sent(2)
	id, received := w.sender().ID, w.clock.Now()
	c.write(t, floorOf(180, "law")...)
	_, err := c.Delete(ctx, ben, id, run, "a reason")
	require.Equal(t, "retained", codeOf(err))
	until, err := time.Parse(time.RFC3339, detailsOf(t, err)["until"].(string))
	require.NoError(t, err)
	require.WithinDuration(t, received.Add(180*24*time.Hour), until, time.Second)
	require.Empty(t, w.stones())
	require.Empty(t, w.store.names("note/"), "a refused deletion leaves no note")
	require.Len(t, w.store.names("key/"+w.device+"/"+run+"/"), 1)

	w.clock.Add(179 * 24 * time.Hour)
	_, err = c.Delete(ctx, ben, id, run, "a reason")
	require.Equal(t, "retained", codeOf(err))
	w.clock.Add(25 * time.Hour)
	got, err := c.Delete(ctx, ben, id, run, "a reason")
	require.NoError(t, err)
	require.Equal(t, domain.DeletionRemoved, got.State)
	report := w.verified()
	require.Equal(t, 0, report.Exit(), report.Verdict())
}

func TestDelete_AHoldAndItsRelease(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	run, _ := w.sent(2)
	other, _ := w.sent(2)
	is := w.sender()
	for name, hold := range map[string][]record.Member{
		"vh_stream": holdOn("vh_stream", w.device, run),
		"vh_sender": {text("kind", kindHold), text("id", "vh_sender"), text("scope", domain.HoldSender), text("device_id", w.device)},
		"vh_person": {text("kind", kindHold), text("id", "vh_person"), text("scope", domain.HoldPerson), text("ref", is.Owner)},
		"vh_tenant": {text("kind", kindHold), text("id", "vh_tenant"), text("scope", domain.HoldTenant)},
		"vh_newer":  {text("kind", kindHold), text("id", "vh_newer"), text("scope", "a scope of a later version")},
	} {
		c.write(t, hold...)
		_, err := c.Delete(ctx, ben, is.ID, run, "a reason")
		require.Equal(t, "held", codeOf(err), name)
		require.Equal(t, name, detailsOf(t, err)["hold"])
		c.write(t, text("kind", kindRelease), text("hold", name))
	}
	c.write(t, holdOn("vh_one", w.device, run)...)
	_, err := c.Delete(ctx, ben, is.ID, other, "a reason")
	require.NoError(t, err, "a stream that the hold does not name")
	c.write(t, text("kind", kindRelease), text("hold", "vh_one"))
	_, err = c.Delete(ctx, ben, is.ID, run, "a reason")
	require.NoError(t, err)
	report := w.verified()
	require.Equal(t, 0, report.Exit(), report.Verdict())
}

// A row that somebody removed is noticed, and never lets a deletion through.
func TestDelete_ARowOfAHoldIsRemoved(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	run, _ := w.sent(2)
	id := w.sender().ID
	c.write(t, holdOn("vh_one", w.device, run)...)
	require.NoError(t, c.Rules.Keep(ctx))
	require.Len(t, w.ruled.holds, 1)
	require.Zero(t, w.told.raised[StateAlert])

	w.ruled.holds = nil
	require.NoError(t, c.Rules.Keep(ctx))
	require.Equal(t, 1, w.told.raised[StateAlert])
	require.Len(t, w.ruled.holds, 1, "the tables are built again")

	// A copy that starts with the wrong tables. While they cannot be built again nothing is deleted.
	w.ruled.holds = nil
	second := w.copy()
	w.ruled.down = true
	_, err := second.Delete(ctx, ben, id, run, "a reason")
	require.Equal(t, "state_unknown", codeOf(err))
	w.ruled.down = false
	_, err = second.Delete(ctx, ben, id, run, "a reason")
	require.Equal(t, "held", codeOf(err))
	require.Equal(t, 2, w.told.raised[StateAlert])
	require.Empty(t, w.stones())
}

// Whichever block comes second is judged against the first: a tombstone under a hold is never written.
func TestDelete_AHoldAtTheSameMoment(t *testing.T) {
	for range 5 {
		w := newWaiting(t)
		run, _ := w.sent(2)
		id, second := w.sender().ID, w.copy()
		require.NoError(t, second.Ledger.Follow(t.Context()))
		require.NoError(t, second.Rules.Ready(t.Context()))
		hold, _ := ruleEntry(t, second.Rules.now, holdOn("vh_one", w.device, run)...)
		var deleted, held error
		var both sync.WaitGroup
		both.Go(func() { _, deleted = w.c.Delete(t.Context(), ben, id, run, "a reason") })
		both.Go(func() { _, held = second.people.l.Append(t.Context(), hold) })
		both.Wait()
		require.NoError(t, held)
		stands := false
		require.NoError(t, w.reader().Blocks(t.Context(), 0, func(b *ledger.Block) error {
			for _, e := range b.Entries {
				stands = stands || e.Kind == kindHold
				require.False(t, stands && e.Kind == ledger.KindTombstone, "a tombstone after the hold")
			}
			return nil
		}))
		if len(w.stones()) == 0 {
			require.Equal(t, "held", codeOf(deleted))
		} else {
			require.NoError(t, deleted)
		}
	}
}

// What the entries before one forbid is not written, and neither is an entry with the state of another moment.
func TestRules_Judge(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	c.write(t, floorOf(180, "law")...)
	now := c.Rules.now
	for name, members := range map[string][]record.Member{
		"a lower floor":                         floorOf(90, "law"),
		"a weaker ground":                       floorOf(365, "policy"),
		"a release of nothing":                  {text("kind", kindRelease), text("hold", "vh_none")},
		"a hold without a scope":                {text("kind", kindHold), text("id", "vh_one")},
		"a member that says nothing":            append(floorOf(365, "law"), record.Field("max_days", record.WholeValue(0))),
		"an end by age that is under its floor": append(floorOf(365, "law"), record.Field("max_days", record.WholeValue(30))),
	} {
		_, err := c.people.l.Append(ctx, record.ObjectValue(append(members, text("state", now.digest()))...))
		require.ErrorIs(t, err, errRule, name)
	}
	_, err := c.people.l.Append(ctx, record.ObjectValue(append(floorOf(365, "law"), text("state", now.digest()))...))
	require.ErrorIs(t, err, errMoved, "the state before the entry, not after it")
	_, err = c.people.l.Append(ctx, record.ObjectValue(floorOf(365, "law")...))
	require.ErrorIs(t, err, errMoved, "no state")
	require.Equal(t, now.digest(), c.Rules.now.digest())
}

// An erasure goes before a floor that the organisation chose itself, and not before one that the law gives.
func TestRules_AnErasure(t *testing.T) {
	at := start
	h := history{device: "d", stream: "s", spans: []span{{first: 1, last: 5, class: "default", at: at.UnixMicro()}}}
	for ground, want := range map[string]string{"policy": "", "law": "retained", "claims": "retained"} {
		e, err := ledger.NewEntry(record.ObjectValue(floorOf(180, ground)...))
		require.NoError(t, err)
		r := newRules()
		require.NoError(t, r.fold(e, 1, 0, at.UnixMicro()))
		require.Equal(t, "retained", codeOf(r.forbids(h, 5, domain.CauseErasure, false, at.Add(time.Hour))), "one person alone")
		err = r.forbids(h, 5, domain.CauseErasure, true, at.Add(time.Hour))
		if want == "" {
			require.NoError(t, err)
		} else {
			require.Equal(t, want, codeOf(err), ground)
		}
		require.Equal(t, "retained", codeOf(r.forbids(h, 5, domain.CauseRequest, true, at.Add(time.Hour))), ground)
	}
}

// longChain is a ledger of blocks that nobody signed.
type longChain []*ledger.Block

func (c longChain) Block(_ context.Context, n int64) (*ledger.Block, error) { return c[n-1], nil }
func (c longChain) Blocks(_ context.Context, n int64, each func(b *ledger.Block) error) error {
	for _, b := range c[n:] {
		if err := each(b); err != nil {
			return err
		}
	}
	return nil
}

// A hold of 10,000 blocks ago counts for a copy that starts, whatever the tables say.
func TestRules_AnOldHold(t *testing.T) {
	hold, after := ruleEntry(t, newRules(), holdOn("vh_old", device(1), runA)...)
	chain := make(longChain, 10_000)
	for i := range chain {
		chain[i] = blockOf(t, int64(i+1))
	}
	chain[2] = blockOf(t, 3, hold)
	stands := domain.Hold{ID: "vh_old", Scope: domain.HoldStream, Device: device(1), Stream: runA, Block: 3}
	for name, c := range map[string]struct {
		rows   *ruledRows
		raised int
	}{
		"empty tables":                            {&ruledRows{}, 0},
		"tables as they should be":                {&ruledRows{applied: 9_000, holds: []domain.Hold{stands}}, 0},
		"tables that lack it":                     {&ruledRows{applied: 9_000}, 1},
		"tables with one that the ledger has not": {&ruledRows{applied: 2, holds: []domain.Hold{stands}}, 1},
	} {
		alerts := &told{on: map[string]map[string]any{}, raised: map[string]int{}, events: map[string][]string{}}
		r := NewRules(RulesOptions{Rows: c.rows, Chain: chain, Alerts: alerts, Events: alerts, Clock: testkit.Clock(start)})
		r.Seen(chain[9_999]) // the copy starts at the mark
		require.Equal(t, "state_unknown", codeOf(r.Judge([][]ledger.Entry{{entryOf(t, hold)}})[0]), name)
		require.NoError(t, r.Ready(t.Context()), name)
		require.Equal(t, after.digest(), r.now.digest(), name)
		require.Equal(t, c.raised, alerts.raised[StateAlert], name)
		require.Equal(t, []domain.Hold{stands}, c.rows.holds, name)
		require.EqualValues(t, 10_000, c.rows.applied, name)
	}
}

// Ending the first month leaves the second readable. The stream goes on, and can be deleted whole later.
func TestEndFirst_AMonthOfAStream(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	run, first := w.sent(3)
	w.clock.Add(32 * 24 * time.Hour)
	w.d.Add(t, run, 3)
	second := w.d.Seal(t, run)
	_, err := c.Take(ctx, anna, w.sealed(w.d, run, first+1, second))
	require.NoError(t, err)
	is := w.sender()
	keys := w.store.names("key/" + w.device + "/" + run + "/")
	require.Len(t, keys, 2)
	_, err = c.EndFirst(ctx, ben, is.ID, run, first-1, "a reason")
	require.Equal(t, "invalid_request", codeOf(err), "a record in the middle of a segment")
	_, err = c.EndFirst(ctx, ben, is.ID, run, 0, "a reason")
	require.Equal(t, "invalid_request", codeOf(err))

	got, err := c.EndFirst(ctx, ben, is.ID, run, first, "a reason")
	require.NoError(t, err)
	require.Equal(t, [3]any{int64(1), first, domain.DeletionRemoved}, [3]any{got.First, got.Last, got.State})
	require.Equal(t, keys[1:], w.store.names("key/"+w.device+"/"+run+"/"))
	h, err := c.history(ctx, is, run)
	require.NoError(t, err)
	require.Equal(t, [2]int64{first, second}, [2]int64{h.ended, h.last()})
	read := func(i int) error {
		_, err := c.Segments.Read(ctx, segment.Stream{Owner: is.Owner, Device: w.device, ID: run}, w.objectsOf(run)[i], h.spans[i].key)
		return err
	}
	require.ErrorIs(t, read(0), segment.ErrKeyGone)
	require.NoError(t, read(1), "the second month")
	report := w.verified()
	require.Equal(t, 0, report.Exit(), report.Verdict())

	// Every copy goes on with the stream, one that starts too.
	later := w.copy()
	next := second
	for _, one := range []*copyOf{c, later} {
		w.d.Add(t, run, 1)
		from := next + 1
		next = w.d.Seal(t, run)
		_, err = one.Take(ctx, anna, w.sealed(w.d, run, from, next))
		require.NoError(t, err)
	}
	again, err := c.EndFirst(ctx, ben, is.ID, run, first, "a reason")
	require.NoError(t, err)
	require.Equal(t, got.ID, again.ID)
	whole, err := later.Delete(ctx, ben, is.ID, run, "a reason")
	require.NoError(t, err)
	require.Equal(t, [2]any{next, domain.DeletionRemoved}, [2]any{whole.Last, whole.State})
	require.Empty(t, w.store.names("key/"+w.device+"/"+run+"/"))
	heads, _, _, err := w.copy().Heads(ctx, anna, w.device, []string{run}, nil)
	require.NoError(t, err)
	require.True(t, heads[0].Deleted, "a copy that starts after the deletion")
}

func (w *waitingWorld) objectsOf(run string) (out []string) {
	w.t.Helper()
	for _, name := range w.held() {
		if len(name) > 4 && name[:len("seg/"+w.device+"/"+run)] == "seg/"+w.device+"/"+run {
			out = append(out, name)
		}
	}
	return out
}

// A tombstone that a copy meets before the head of its stream: an older block tells whether that was the head.
func TestHeads_ATombstoneBeforeTheHead(t *testing.T) {
	stone := func(last int64) record.Value {
		return record.ObjectValue(text("kind", ledger.KindTombstone), text("device_id", device(1)), text("stream", runA),
			record.Field("first", record.WholeValue(1)), record.Field("last", record.WholeValue(last)))
	}
	id := streamID{device(1), runA}
	for last, closed := range map[int64]bool{3: false, 6: true} {
		chain := longChain{blockOf(t, 1, segmentOf(device(1), runA, 1, 3)), blockOf(t, 2, segmentOf(device(1), runA, 4, 6)), blockOf(t, 3, stone(last))}
		h := newHeads(chain)
		require.NoError(t, h.see(t.Context(), chain[2]))
		_, known := h.streams[id]
		require.False(t, known)
		require.NoError(t, h.below(t.Context()))
		require.Equal(t, [2]any{int64(6), closed}, [2]any{h.streams[id].seq, h.streams[id].closed})
	}
}

// A segment that comes while the history is read is known to the judge: its key is not destroyed with the earlier ones.
func TestRules_ASegmentWhileTheHistoryIsRead(t *testing.T) {
	r := NewRules(RulesOptions{Rows: &ruledRows{}, Chain: longChain{}, Alerts: &told{}, Events: &told{}, Clock: testkit.Clock(start)})
	r.known = true
	id := streamID{device(1), runA}
	// Both have the data key of the same month.
	first, second := blockOf(t, 1, segmentOf(device(1), runA, 1, 3)), blockOf(t, 2, segmentOf(device(1), runA, 4, 6))
	r.Seen(first)
	r.watch(id)
	h := history{device: id.device, stream: id.stream}.take(first)
	r.Seen(second)
	r.propose(h)
	head, _ := h.ends(3)
	stone := func(last int64, head record.Hash) []ledger.Entry {
		return []ledger.Entry{entryOf(t, record.ObjectValue(text("kind", ledger.KindTombstone), text("device_id", id.device), text("stream", id.stream),
			record.Field("first", record.WholeValue(1)), record.Field("last", record.WholeValue(last)), text("head", head.String())))}
	}
	require.ErrorIs(t, r.Judge([][]ledger.Entry{stone(3, head)})[0], errMoved)
	all, _ := h.take(second).ends(6)
	out := r.Judge([][]ledger.Entry{stone(6, all), stone(6, all)})
	require.NoError(t, out[0])
	require.ErrorIs(t, out[1], errMoved, "the same records end once")
	r.forget(id)
	require.ErrorIs(t, r.Judge([][]ledger.Entry{stone(6, all)})[0], errNotReady)
}

// A hold that does not say what it holds is read as one over everything.
func TestHold_NamesNothing(t *testing.T) {
	for _, scope := range []string{domain.HoldStream, domain.HoldSender, domain.HoldPerson, domain.HoldTenant, "later"} {
		require.True(t, domain.Hold{ID: "vh_one", Scope: scope}.Covers("d", "s", "p"), scope)
	}
	require.False(t, domain.Hold{Scope: domain.HoldPerson, Ref: "q"}.Covers("d", "s", "p"))
}
