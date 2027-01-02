package ingest

import (
	"testing"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/persons"
	"github.com/stretchr/testify/require"
)

const aDay = 24 * time.Hour

func (c *copyOf) put(t *testing.T, name string, least, most int64, ground string) error {
	t.Helper()
	_, _, err := c.PutClass(t.Context(), ben, ClassAsked{Class: name, MinDays: least, MaxDays: most, Ground: ground})
	return err
}

// A class counts after its delay, its floor and its ground only rise, and another change waits for the first.
func TestPutClass(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	for name, of := range map[string]struct {
		c    ClassAsked
		code string
	}{
		"a name of another form": {ClassAsked{Class: "Long", Ground: "law"}, "invalid_request"},
		"a floor under 0":        {ClassAsked{Class: "long", MinDays: -1, Ground: "law"}, "invalid_request"},
		"a floor of ages":        {ClassAsked{Class: "long", MinDays: 36_501, Ground: "law"}, "invalid_request"},
		"an end under the floor": {ClassAsked{Class: "long", MinDays: 10, MaxDays: 9, Ground: "law"}, "invalid_request"},
		"no ground":              {ClassAsked{Class: "long", MinDays: 10}, "invalid_request"},
		"the built-in class":     {ClassAsked{Class: "acts", MinDays: 10, Ground: "law"}, "class_built_in"},
	} {
		_, _, err := c.PutClass(ctx, ben, of.c)
		require.Equal(t, of.code, codeOf(err), name)
	}
	first, _, err := c.PutClass(ctx, ben, ClassAsked{Class: "long", MinDays: 180, MaxDays: 400, Ground: "law"})
	require.NoError(t, err)
	require.Equal(t, w.clock.Now().Add(7*aDay).UnixMicro(), first.From)
	again, _, err := c.PutClass(ctx, ben, ClassAsked{Class: "long", MinDays: 180, MaxDays: 400, Ground: "law"})
	require.NoError(t, err)
	require.Equal(t, first.From, again.From, "the same change is not written twice")
	require.Equal(t, "change_pending", codeOf(c.put(t, "long", 200, 400, "law")))
	require.True(t, w.told.isOn(RetentionAlert))

	w.clock.Add(7 * aDay)
	require.NoError(t, c.Rules.Keep(ctx))
	require.False(t, w.told.isOn(RetentionAlert))
	require.Equal(t, "floor_lowered", codeOf(c.put(t, "long", 179, 400, "law")))
	require.Equal(t, "ground_lowered", codeOf(c.put(t, "long", 200, 400, "policy")))

	// A lower end counts only after the delay, and can be taken back before.
	require.NoError(t, c.put(t, "long", 180, 200, "law"))
	end := func() int64 { return c.Rules.view().class("long", w.clock.Now().UnixMicro()).MaxDays }
	w.clock.Add(6 * aDay)
	require.EqualValues(t, 400, end())
	require.NoError(t, c.WithdrawClass(ctx, ben, "long"))
	w.clock.Add(2 * aDay)
	require.EqualValues(t, 400, end())
	require.Equal(t, "nothing_pending", codeOf(c.WithdrawClass(ctx, ben, "long")))
	require.NoError(t, c.put(t, "long", 180, 200, "law"))
	w.clock.Add(7*aDay - 30*time.Second)
	require.Equal(t, "nothing_pending", codeOf(c.WithdrawClass(ctx, ben, "long")), "the last minute is too late")
	w.clock.Add(time.Minute)
	require.EqualValues(t, 200, end())

	// A class that was taken back before it ever counted is gone, in the tables too.
	require.NoError(t, c.put(t, "short", 5, 0, "policy"))
	require.NoError(t, c.WithdrawClass(ctx, ben, "short"))
	require.NoError(t, c.Rules.Keep(ctx))
	for _, row := range w.ruled.changes {
		require.Equal(t, "long", row.Class)
	}
	report := w.verified()
	require.Equal(t, 0, report.Exit(), report.Verdict())
}

// What a moved sender sends after the time of the move has the new class, and the older segments keep theirs.
func TestMove(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	id := w.sender().ID
	_, _, err := c.Move(ctx, ben, id, "long")
	require.Equal(t, "class_not_found", codeOf(err))
	require.NoError(t, c.put(t, "long", 180, 0, "law"))
	_, _, err = c.Move(ctx, ben, id, "long")
	require.Equal(t, "class_not_found", codeOf(err), "it does not count yet")
	_, _, err = c.Move(ctx, ben, id, "acts")
	require.Equal(t, "class_built_in", codeOf(err))
	w.clock.Add(7 * aDay)

	is, _, err := c.Move(ctx, ben, id, "long")
	require.NoError(t, err)
	require.Equal(t, [2]string{"default", "long"}, [2]string{is.Class, is.Next})
	require.NoError(t, c.Rules.Keep(ctx))
	require.True(t, w.told.isOn(RetentionAlert))
	before, _ := w.sent(2)
	w.clock.Add(7 * aDay)
	require.NoError(t, c.Rules.Keep(ctx))
	require.False(t, w.told.isOn(RetentionAlert))
	after, _ := w.sent(2)
	classes := map[string]string{}
	require.NoError(t, w.reader().Blocks(ctx, 0, func(b *ledger.Block) error {
		for _, e := range b.Entries {
			if e.Kind == ledger.KindSegment {
				run, _ := e.Value.Get("stream").Text()
				classes[run], _ = e.Value.Get("class").Text()
			}
		}
		return nil
	}))
	require.Equal(t, map[string]string{before: "", after: "long"}, classes)
	_, err = c.Delete(ctx, ben, id, before, "a reason")
	require.NoError(t, err)
	_, err = c.Delete(ctx, ben, id, after, "a reason")
	require.Equal(t, "retained", codeOf(err))

	// A move that waits is taken back by the class that the sender has.
	_, _, err = c.Move(ctx, ben, id, "default")
	require.NoError(t, err)
	is, _, err = c.Move(ctx, ben, id, "long")
	require.NoError(t, err)
	require.Empty(t, is.Next)
	require.Equal(t, "long", is.Class)
	w.clock.Add(180 * aDay)
	_, err = c.Delete(ctx, ben, id, after, "a reason")
	require.NoError(t, err)
	report := w.verified()
	require.Equal(t, 0, report.Exit(), report.Verdict())
}

// With the setting on a class and a move need a second person, and the entry names both.
func TestClasses_TwoPersons(t *testing.T) {
	w := newWaiting(t)
	w.two = true
	c, ctx := w.c, t.Context()
	long := ClassAsked{Class: "long", MinDays: 10, Ground: "law"}
	_, _, err := c.PutClass(ctx, caller{owner: persons.Person{ID: "key_one", Kind: persons.KindKey}}, long)
	require.Equal(t, "member_needed", codeOf(err))
	_, asked, err := c.PutClass(ctx, ben, long)
	require.NoError(t, err)
	require.NotEmpty(t, asked.ID)
	require.Empty(t, c.Rules.view().classes)
	long.MinDays = 20
	_, _, err = c.PutClass(ctx, ben, long)
	require.Equal(t, "change_pending", codeOf(err), "another wish is not taken for the first")
	_, _, err = c.ConfirmChange(ctx, ben, asked.ID)
	require.Equal(t, "same_person", codeOf(err))
	_, err = c.Confirm(ctx, anna, asked.ID)
	require.Equal(t, "deletion_not_found", codeOf(err))
	is, _, err := c.ConfirmChange(ctx, anna, asked.ID)
	require.NoError(t, err)
	require.EqualValues(t, 10, is.MinDays)
	require.Empty(t, w.waits.rows)
	_, _, err = c.ConfirmChange(ctx, anna, asked.ID)
	require.Equal(t, "change_not_found", codeOf(err))
	w.clock.Add(7 * aDay)

	id := w.sender().ID
	_, asked, err = c.Move(ctx, ben, id, "long")
	require.NoError(t, err)
	require.Empty(t, w.sender().Next)
	_, moved, err := c.ConfirmChange(ctx, anna, asked.ID)
	require.NoError(t, err)
	require.Equal(t, "long", moved.Next)

	long.MinDays = 30
	_, asked, err = c.PutClass(ctx, ben, long)
	require.NoError(t, err)
	require.NoError(t, c.WithdrawClass(ctx, ben, "long"), "a wish that nobody confirmed")
	_, _, err = c.ConfirmChange(ctx, anna, asked.ID)
	require.Equal(t, "change_not_found", codeOf(err))

	both := 0
	require.NoError(t, w.reader().Blocks(ctx, 0, func(b *ledger.Block) error {
		for _, e := range b.Entries {
			by, _ := e.Value.Get("by").Get("ref").Text()
			if second, ok := e.Value.Get("second").Get("ref").Text(); ok && by != "" && by != second {
				both++
			}
		}
		return nil
	}))
	require.Equal(t, 2, both)
}

// Whoever deleted something cannot have their own opening destroyed until the floor of the class acts ends, which is that of
// the longest class and a year at least.
func TestRules_TheOpeningOfWhoActed(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	run, _ := w.sent(2)
	_, err := c.Delete(ctx, ben, w.sender().ID, run, "a reason")
	require.NoError(t, err)
	ref, _ := w.stones()[0].Get("by").Get("ref").Text()
	require.NotEmpty(t, ref)
	stone := entryOf(t, record.ObjectValue(text("kind", ledger.KindTombstone), text("ref", ref), text("cause", domain.CauseErasure),
		record.Field("by", record.ObjectValue(text("kind", "system")))))
	judge := func() error {
		t.Helper()
		require.NoError(t, c.Rules.Ready(ctx))
		done, err := c.Rules.Actor(ctx, ref)
		require.NoError(t, err)
		defer done()
		return c.Rules.Judge([][]ledger.Entry{{stone}})[0]
	}
	require.ErrorIs(t, c.Rules.Judge([][]ledger.Entry{{stone}})[0], errNotReady, "nobody read when they acted")
	require.Equal(t, "retained", codeOf(judge()))
	w.clock.Add(364 * aDay)
	require.Equal(t, "retained", codeOf(judge()))
	w.clock.Add(2 * aDay)
	require.NoError(t, judge())

	hold, err := c.Hold(ctx, ben, HoldAsked{Scope: domain.HoldTenant, Reason: "a"})
	require.NoError(t, err)
	_, _, err = c.PutClass(ctx, anna, ClassAsked{Class: "long", MinDays: 1000, Ground: "law"})
	require.NoError(t, err)
	w.clock.Add(366 * aDay)
	require.Equal(t, "held", codeOf(judge()))
	_, err = c.Release(ctx, carl, hold.ID, "over")
	require.NoError(t, err)
	require.Equal(t, "retained", codeOf(judge()), "the longest class counts")
	w.clock.Add(700 * aDay)
	require.NoError(t, judge())
}
