package ingest

import (
	"sync"
	"testing"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/segment"
	"github.com/stretchr/testify/require"
)

// aged is a world whose sender has a class that ends after so many days, on the first day of a month.
func aged(t *testing.T, days int64) *waitingWorld {
	w := newWaiting(t)
	require.NoError(t, w.c.put(t, "short", 0, days, "policy"))
	w.clock.Add(7 * aDay)
	_, _, err := w.c.Move(t.Context(), ben, w.sender().ID, "short")
	require.NoError(t, err)
	w.clock.Add(7 * aDay)
	now := w.clock.Now().UTC()
	w.clock.Add(time.Date(now.Year(), now.Month()+1, 1, 0, 0, 0, 0, time.UTC).Sub(now))
	return w
}

// more sends the next records of a run and gives the last one.
func (w *waitingWorld) more(run string, from int64) int64 {
	w.t.Helper()
	w.d.Add(w.t, run, 2)
	last := w.d.Seal(w.t, run)
	_, err := w.c.Take(w.t.Context(), anna, w.sealed(w.d, run, from, last))
	require.NoError(w.t, err)
	return last
}

func (w *waitingWorld) keysOf(run string) []string {
	return w.store.names("key/" + w.device + "/" + run + "/")
}

func TestAge_AMonthEndsAndTheNextStays(t *testing.T) {
	w := aged(t, 30)
	c, ctx := w.c, t.Context()
	run, _ := w.sent(2)
	w.clock.Add(20 * aDay)
	first := w.more(run, w.head(run).Seq+1)
	w.clock.Add(15 * aDay)
	second := w.more(run, first+1)
	keys := w.keysOf(run)
	require.Len(t, keys, 2)

	w.clock.Add(14 * aDay)
	require.NoError(t, c.Age(ctx))
	require.Equal(t, keys, w.keysOf(run), "day 49")
	require.Empty(t, w.stones())

	// On day 51 two copies look at once, and the store does not remove the key.
	w.clock.Add(2 * aDay)
	w.store.keep = "key/"
	other := w.copy()
	var both sync.WaitGroup
	for _, one := range []*copyOf{c, other} {
		both.Go(func() { require.NoError(t, one.Age(ctx)) })
	}
	both.Wait()
	require.NoError(t, c.Age(ctx))
	stones := w.stones()
	require.Len(t, stones, 1)
	last, _ := stones[0].Get("last").Whole()
	cause, _ := stones[0].Get("cause").Text()
	kind, _ := stones[0].Get("by").Get("kind").Text()
	require.Equal(t, [3]any{first, "retention", "system"}, [3]any{last, cause, kind})
	shown := func() string {
		out, _, err := c.Deletions.shown(ctx, w.sender(), run)
		require.NoError(t, err)
		return out.State
	}
	require.Equal(t, domain.DeletionBegun, shown())
	require.NoError(t, c.Deletions.Keep(ctx))
	require.Equal(t, keys, w.keysOf(run), "the store refuses a second time")
	require.Equal(t, domain.DeletionBegun, shown())
	w.store.keep = ""
	require.NoError(t, c.Deletions.Keep(ctx))
	require.Equal(t, domain.DeletionRemoved, shown())
	require.Equal(t, keys[1:], w.keysOf(run))

	is := w.sender()
	h, err := c.history(ctx, is, run)
	require.NoError(t, err)
	names := w.objectsOf(run)
	at := segment.Stream{Owner: is.Owner, Device: w.device, ID: run}
	_, err = c.Segments.Read(ctx, at, names[0], h.spans[0].key)
	require.ErrorIs(t, err, segment.ErrKeyGone)
	_, err = c.Segments.Read(ctx, at, names[2], h.spans[2].key)
	require.NoError(t, err)
	report := w.verified()
	require.Equal(t, 0, report.Exit(), report.Verdict())
	require.Equal(t, second+3, w.more(run, second+1))
}

// Every record of a stream can end for its age, and the stream goes on. A deletion ends it for good.
func TestAge_AStreamThatEndedGoesOn(t *testing.T) {
	w := aged(t, 30)
	c, ctx := w.c, t.Context()
	run, first := w.sent(2)
	w.clock.Add(62 * aDay)
	require.NoError(t, c.Age(ctx))
	require.Empty(t, w.keysOf(run))
	require.Len(t, w.stones(), 1)

	heads, _, _, err := w.copy().Heads(ctx, anna, w.device, []string{run}, nil)
	require.NoError(t, err)
	require.Equal(t, [2]any{false, first}, [2]any{heads[0].Deleted, heads[0].Seq}, "a copy that starts after the end")
	second := w.more(run, first+1)
	require.Len(t, w.keysOf(run), 1)
	require.NoError(t, c.Deletions.Keep(ctx))
	require.Len(t, w.keysOf(run), 1, "the end of the first records leaves the new key")
	w.clock.Add(62 * aDay)
	require.NoError(t, c.Age(ctx))
	require.Empty(t, w.keysOf(run))

	id := w.sender().ID
	got, err := c.Delete(ctx, ben, id, run, "a reason")
	require.NoError(t, err)
	require.Equal(t, [2]any{domain.CauseRequest, second}, [2]any{got.Cause, got.Last})
	w.d.Add(t, run, 1)
	_, err = c.Take(ctx, anna, w.sealed(w.d, run, second+1, w.d.Seal(t, run)))
	require.Equal(t, "stream_deleted", codeOf(err))
	report := w.verified()
	require.Equal(t, 0, report.Exit(), report.Verdict())
}

func TestAge_WhatStays(t *testing.T) {
	for name, of := range map[string]struct {
		world func(t *testing.T) *waitingWorld
		then  func(t *testing.T, w *waitingWorld, run string)
		ends  bool
	}{
		"a class without an end": {world: newWaiting},
		"a hold over the stream": {world: func(t *testing.T) *waitingWorld { return aged(t, 30) }, then: func(t *testing.T, w *waitingWorld, run string) {
			_, err := w.c.Hold(t.Context(), ben, HoldAsked{Scope: domain.HoldTenant, Reason: "a dispute"})
			require.NoError(t, err)
		}},
		"nothing in the way": {world: func(t *testing.T) *waitingWorld { return aged(t, 30) }, ends: true},
	} {
		t.Run(name, func(t *testing.T) {
			w := of.world(t)
			run, _ := w.sent(2)
			if of.then != nil {
				of.then(t, w, run)
			}
			for range 10 {
				w.clock.Add(366 * aDay)
				require.NoError(t, w.c.Age(t.Context()))
			}
			require.Equal(t, of.ends, len(w.stones()) == 1)
			require.Equal(t, of.ends, len(w.keysOf(run)) == 0)
		})
	}
}

// A record that came in the month that ends still waits for its seal under the same key. One of a later month does not delay.
func TestAge_ARecordWaits(t *testing.T) {
	w := aged(t, 1)
	c, ctx := w.c, t.Context()
	w.store.now = w.clock.Now
	run, last := w.sent(2)
	now := w.clock.Now()
	w.clock.Add(now.AddDate(0, 1, 0).Sub(now) - time.Hour)
	w.d.Add(t, run, 1)
	_, err := c.Take(ctx, anna, w.unsealed(w.d, run, last+1, last+1))
	require.NoError(t, err)
	require.Len(t, w.waiting(), 1)
	w.clock.Add(2 * aDay)
	require.NoError(t, c.Age(ctx))
	require.Empty(t, w.stones())
	w.clock.Add(7 * aDay)
	c.Sweep(ctx)
	_, err = c.Take(ctx, anna, w.unsealed(w.d, run, last+1, last+1))
	require.NoError(t, err)
	require.Len(t, w.waiting(), 1)
	require.NoError(t, c.Age(ctx))
	require.Len(t, w.stones(), 1)
}

// A month whose segments lie between those of another ends with it, and a class that keeps for ever keeps its month.
func TestAging_Months(t *testing.T) {
	at := time.Date(2027, 3, 1, 0, 0, 0, 0, time.UTC)
	now := rules{classes: map[string][]domain.ClassChange{"short": {{Class: "short", MaxDays: 10}}}}
	a := &aging{keys: map[string]int{}}
	add := func(month, class string, first, last int64, on time.Time) {
		a.take(ledger.Entry{Kind: ledger.KindSegment, Value: record.ObjectValue(text("kind", "segment"), text("device_id", "d"),
			text("stream", "s"), record.Field("first", record.WholeValue(first)), record.Field("last", record.WholeValue(last)),
			text("head", record.Hash{}.String()), text("class", class), text("key", "key/d/s/"+month+".key"))}, on.UnixMicro())
	}
	through := func(days int) int64 { n, _ := a.through(now, at.AddDate(0, 0, days)); return n }
	add("202703", "short", 1, 2, at.AddDate(0, 0, 30))
	add("202704", "short", 3, 4, at.AddDate(0, 0, 31))
	add("202703", "short", 5, 6, at.AddDate(0, 0, 31))
	add("202705", "short", 7, 8, at.AddDate(0, 0, 70))
	require.EqualValues(t, 0, through(60), "April is not over")
	require.EqualValues(t, 6, through(62))
	require.EqualValues(t, 8, through(95))
	add("202706", "", 9, 10, at.AddDate(0, 0, 100))
	add("202707", "short", 11, 12, at.AddDate(0, 0, 130))
	require.EqualValues(t, 8, through(4000), "a month that stays keeps the later ones")
}
