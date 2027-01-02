package ingest

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/persons"
)

var carl = caller{owner: persons.Person{ID: "usr_carl", Kind: persons.KindPerson}, hash: "c"}

// erasures are the tables of the erasures.
type erasures struct {
	noted, again []domain.ErasureAsked
}

func (e *erasures) Note(_ context.Context, asked []domain.ErasureAsked) error {
	e.noted = append(e.noted, asked...)
	return nil
}

func (e *erasures) Again(context.Context) ([]domain.ErasureAsked, error) { return e.again, nil }

func (e *erasures) Done(_ context.Context, ref string) error {
	e.again = slices.DeleteFunc(slices.Clone(e.again), func(is domain.ErasureAsked) bool { return is.Ref == ref })
	return nil
}

// standing reads how the erasure of anna stands.
func (w *waitingWorld) standing() Erasure {
	w.t.Helper()
	is, err := ReadErasure(w.t.Context(), w.reader(), w.owner, w.clock.Now())
	require.NoError(w.t, err)
	return is
}

// An erasure with nothing that keeps anything ends the streams, the notes and the opening, once.
func TestErase_AllAtOnce(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	w.sent(2)
	w.sent(3)
	theirs, err := c.Hold(ctx, anna, HoldAsked{Scope: domain.HoldTenant, Reason: "the words of anna"})
	require.NoError(t, err)
	_, err = c.Release(ctx, anna, theirs.ID, "over")
	require.NoError(t, err)
	w.taken.rows = []domain.Export{{ID: "vxp_who", Evidence: &domain.EvidenceAsked{Identities: true}}, {ID: "vxp_plain", Evidence: &domain.EvidenceAsked{}}}
	w.clock.Add(366 * aDay)

	_, err = ReadErasure(ctx, w.reader(), w.owner, w.clock.Now())
	require.Equal(t, "erasure_not_found", codeOf(err))
	_, err = c.Erase(ctx, ben, ids.New("vp"), "asked", false)
	require.Equal(t, "person_not_found", codeOf(err))

	is, err := c.Erase(ctx, ben, w.owner, "asked", false)
	require.NoError(t, err)
	require.False(t, is.Open(), "%+v", is)
	require.Len(t, is.Streams, 2)
	require.Len(t, is.Notes, 2)
	require.Equal(t, []string{w.owner}, c.people.erased)
	require.Equal(t, []string{"vxp_who"}, w.taken.removed)
	require.Equal(t, domain.SenderRetired, w.sender().State)
	for _, n := range is.Notes {
		require.Empty(t, w.store.names("note/"+n.ID))
	}
	for _, stone := range w.stones() {
		cause, _ := stone.Get("cause").Text()
		require.Equal(t, domain.CauseErasure, cause)
	}
	stones := len(w.stones())
	require.Equal(t, 5, stones)

	_, err = c.Erase(ctx, ben, w.owner, "asked again", false)
	require.NoError(t, err)
	require.NoError(t, c.FinishErasures(ctx))
	require.Len(t, w.stones(), stones)
	lines, _ := entriesOf(t, w.world, ledger.KindErasure)
	require.Len(t, lines, 1)
}

// What a floor keeps stays until its day and then ends by itself, also in a copy that starts after the request. The opening
// of who acted stays until the floor of the class acts ends.
func TestErase_EndsByItselfOnTheDay(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	_, _, err := c.PutClass(ctx, ben, ClassAsked{Class: "default", MinDays: 180, Ground: "policy"})
	require.NoError(t, err)
	w.clock.Add(8 * aDay)
	w.sent(2)
	sent := w.clock.Now()
	w.clock.Add(aDay)
	is, err := c.Erase(ctx, ben, w.owner, "asked", false)
	require.NoError(t, err)
	require.Equal(t, Kept{Reason: KeptPolicy, Until: sent.Add(180 * aDay).UnixMicro()}, is.Streams[0].Kept)
	require.Equal(t, KeptActs, is.OpeningKept.Reason)
	require.True(t, is.Offered())
	require.Empty(t, w.stones())
	require.NoError(t, c.FinishErasures(ctx))
	require.Empty(t, w.stones())
	c.stop()

	w.clock.Add(178 * aDay)
	c = w.copy()
	require.NoError(t, c.Rules.Keep(ctx))
	require.NoError(t, c.FinishErasures(ctx))
	require.Empty(t, w.stones(), "one day before")
	w.clock.Add(aDay + time.Second)
	require.NoError(t, c.FinishErasures(ctx))
	require.Len(t, w.stones(), 1)
	require.True(t, w.standing().Streams[0].Ended)
	require.Empty(t, c.people.erased)

	w.clock.Add(time.UnixMicro(w.standing().OpeningKept.Until).Sub(w.clock.Now()) - time.Second)
	require.NoError(t, c.FinishErasures(ctx))
	require.Empty(t, c.people.erased)
	w.clock.Add(time.Second)
	require.NoError(t, c.FinishErasures(ctx))
	require.Equal(t, []string{w.owner}, c.people.erased)
	require.False(t, w.standing().Open())
	require.Empty(t, c.erasing.due)
	by, _ := w.stones()[1].Get("by").Get("kind").Text()
	require.Equal(t, "system", by)
}

// A floor that the organisation chose itself ends for an erasure when a second person confirms it, and never for one alone. A
// floor that the law gives stays.
func TestErase_TwoPersonsEndAFloorOfTheirOwn(t *testing.T) {
	for _, ground := range []string{"policy", "law", "claims"} {
		for _, two := range []bool{false, true} {
			w := newWaiting(t)
			c, ctx := w.c, t.Context()
			_, _, err := c.PutClass(ctx, ben, ClassAsked{Class: "default", MinDays: 400, Ground: ground})
			require.NoError(t, err)
			w.clock.Add(8 * aDay)
			w.two = two
			w.sent(2)

			_, err = c.Erase(ctx, ben, w.owner, "asked", true)
			require.Equal(t, "member_needed", codeOf(err))
			asked, err := c.AskErasure(ctx, ben, w.owner, "asked", true)
			require.NoError(t, err)
			_, is, err := c.ConfirmErasure(ctx, ben, asked.ID)
			require.True(t, is)
			require.Equal(t, "same_person", codeOf(err))
			_, err = c.Confirm(ctx, carl, asked.ID)
			require.Equal(t, "deletion_not_found", codeOf(err), "it is no deletion of a stream")
			require.Empty(t, w.stones())

			out, is, err := c.ConfirmErasure(ctx, carl, asked.ID)
			require.NoError(t, err)
			require.True(t, is)
			require.Equal(t, ground == "policy", out.Streams[0].Ended)
			if ground != "policy" {
				require.Equal(t, ground, out.Streams[0].Kept.Reason)
				require.False(t, out.Offered())
				continue
			}
			second, _ := w.stones()[0].Get("second").Get("ref").Text()
			require.Equal(t, c.people.ref(carl.owner), second)
		}
	}
}

// A hold keeps everything that it covers, and its release lets the erasure go on.
func TestErase_UnderAHold(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	w.sent(2)
	hold, err := c.Hold(ctx, ben, HoldAsked{Scope: domain.HoldSender, Sender: w.sender().ID, Reason: "a"})
	require.NoError(t, err)
	w.clock.Add(366 * aDay)
	is, err := c.Erase(ctx, ben, w.owner, "asked", false)
	require.NoError(t, err)
	require.Equal(t, Kept{Reason: KeptHeld, Hold: hold.ID}, is.Streams[0].Kept)
	require.Equal(t, Kept{Reason: KeptHeld, Hold: hold.ID}, is.OpeningKept)
	require.NoError(t, c.FinishErasures(ctx))
	require.Empty(t, w.stones())
	_, err = c.Release(ctx, ben, hold.ID, "over")
	require.NoError(t, err)
	require.NoError(t, c.FinishErasures(ctx))
	require.False(t, w.standing().Open())
	require.Equal(t, []string{w.owner}, c.people.erased)
}

// Who deleted something yesterday and erases themself loses their streams, and stays known until the floor of acts ends.
func TestErase_OfWhoDeletedSomething(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	run, _ := w.sent(2)
	w.sent(2)
	w.clock.Add(400 * aDay)
	_, err := c.Delete(ctx, anna, w.sender().ID, run, "a reason")
	require.NoError(t, err)
	w.clock.Add(aDay)
	is, err := c.Erase(ctx, anna, w.owner, "I want to go", false)
	require.NoError(t, err)
	require.True(t, is.Streams[0].Ended && is.Streams[1].Ended)
	require.Equal(t, KeptActs, is.OpeningKept.Reason)
	require.GreaterOrEqual(t, is.OpeningKept.Until, w.clock.Now().Add(365*aDay).UnixMicro())
	require.Empty(t, c.people.erased)
}

// Who comes back after the request is not erased again without another one.
func TestErase_SomebodyWhoCameBack(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	w.sent(2)
	_, err := c.Erase(ctx, ben, w.owner, "asked", false)
	require.NoError(t, err)
	back := w.enrol(c, anna, 2)
	require.NoError(t, c.FinishErasures(ctx))
	now, err := c.Registry.view()
	require.NoError(t, err)
	require.NotEqual(t, domain.SenderRetired, now.senders[back.ID].State)
	_, err = c.Erase(ctx, ben, w.owner, "asked again", false)
	require.NoError(t, err)
	now, err = c.Registry.view()
	require.NoError(t, err)
	require.Equal(t, domain.SenderRetired, now.senders[back.ID].State)
}

// Records that wait for their seal are not in the ledger. The erasure is looked at again while there are any.
func TestErase_RecordsThatWait(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	run := w.d.NewRun(t)
	w.d.Add(t, run, 2)
	_, err := c.Take(ctx, anna, w.unsealed(w.d, run, 1, 2))
	require.NoError(t, err)
	require.NotEmpty(t, w.waiting())
	_, err = c.Erase(ctx, ben, w.owner, "asked", false)
	require.NoError(t, err)
	require.NoError(t, c.FinishErasures(ctx))
	require.Equal(t, w.clock.Now().Add(eraseAgain), c.erasing.due[w.owner])
}

// A request that a restore gave up is asked for again on the word of who accepted it, and then carried out.
func TestErase_AfterARestoreThatGaveItUp(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	w.sent(2)
	said := "sha384:" + strings.Repeat("ab", 48)
	owner := c.people.ref(ben.owner)
	w.askedFor.again = []domain.ErasureAsked{{Ref: w.owner, Said: said, Note: ids.New("vnt"), By: owner}}
	require.NoError(t, c.FinishErasures(ctx))
	require.Empty(t, w.askedFor.again)
	require.True(t, w.standing().Streams[0].Ended)
	lines, blocks := entriesOf(t, w.world, ledger.KindErasure)
	require.Len(t, lines, 1)
	require.Contains(t, lines[0], said)
	require.Contains(t, lines[0], owner)
	require.Equal(t, blocks[0], w.askedFor.noted[0].Block)
	require.NoError(t, c.FinishErasures(ctx))
	lines, _ = entriesOf(t, w.world, ledger.KindErasure)
	require.Len(t, lines, 1)
}
