package ingest

import (
	"context"
	"testing"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/persons"
	"github.com/stretchr/testify/require"
)

// waits are the rows of the deletions that wait for a second person.
type waits struct{ rows []domain.Asked }

func (w *waits) Add(_ context.Context, is domain.Asked) error {
	if _, found, _ := w.Of(context.Background(), is.Sender, is.Stream); !found {
		w.rows = append(w.rows, is)
	}
	return nil
}

func (w *waits) Get(_ context.Context, id string) (domain.Asked, bool, error) {
	for _, r := range w.rows {
		if r.ID == id {
			return r, true, nil
		}
	}
	return domain.Asked{}, false, nil
}

func (w *waits) Of(_ context.Context, sender, stream string) (domain.Asked, bool, error) {
	for _, r := range w.rows {
		if r.Sender == sender && r.Stream == stream {
			return r, true, nil
		}
	}
	return domain.Asked{}, false, nil
}

func (w *waits) End(_ context.Context, sender, stream string) error {
	for i, r := range w.rows {
		if r.Sender == sender && r.Stream == stream {
			w.rows = append(w.rows[:i:i], w.rows[i+1:]...)
			return nil
		}
	}
	return nil
}

func (w *waits) Sweep(context.Context) error { return nil }

func TestAsked_OnePersonAsksAndAnotherConfirms(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	run, last := w.sent(3)
	is := w.sender()
	key := persons.Person{ID: "key_one", Kind: persons.KindKey}
	keyOfBen := caller{owner: ben.owner, key: &key, forUser: true}
	alone := caller{owner: key, key: &key}

	_, _, err := c.Ask(ctx, alone, is.ID, run, "a reason")
	require.Equal(t, "member_needed", codeOf(err))
	_, _, err = c.Ask(ctx, ben, is.ID, w.d.NewRun(t), "a reason")
	require.Equal(t, "stream_not_found", codeOf(err))
	_, _, err = c.Ask(ctx, ben, "snd_01JABCDEFGHJKMNPQRSTVWXYZ1", run, "a reason")
	require.Equal(t, "sender_not_found", codeOf(err))
	require.Empty(t, w.waits.rows)

	asked, _, err := c.Ask(ctx, keyOfBen, is.ID, run, "the customer asked for it")
	require.NoError(t, err)
	require.Equal(t, w.clock.Now().Add(7*24*time.Hour), asked.Ends)
	require.Empty(t, w.stones(), "the ledger has nothing of it")
	require.Empty(t, w.store.names("note/"))
	require.NotEmpty(t, w.store.names("key/"+w.device+"/"+run+"/"))
	second, _, err := c.Ask(ctx, anna, is.ID, run, "another reason")
	require.NoError(t, err)
	require.Equal(t, asked, second, "the first one waits")

	for name, by := range map[string]caller{"ben with the key": keyOfBen, "ben without it": ben} {
		_, err = c.Confirm(ctx, by, asked.ID)
		require.Equal(t, "same_person", codeOf(err), name)
	}
	_, err = c.Confirm(ctx, alone, asked.ID)
	require.Equal(t, "member_needed", codeOf(err))
	_, err = c.Confirm(ctx, anna, "vda_other")
	require.Equal(t, "deletion_not_found", codeOf(err))
	require.Empty(t, w.stones())

	got, err := c.Confirm(ctx, anna, asked.ID)
	require.NoError(t, err)
	require.Equal(t, [3]any{run, last, domain.DeletionRemoved}, [3]any{got.Stream, got.Last, got.State})
	stones := w.stones()
	require.Len(t, stones, 1)
	text := func(v record.Value, name string) string { s, _ := v.Get(name).Text(); return s }
	by, confirmed := stones[0].Get("by"), stones[0].Get("second")
	require.Equal(t, [2]string{"key", "person"}, [2]string{text(by, "kind"), text(confirmed, "kind")})
	refs := map[string]bool{text(by, "ref"): true, text(by, "for"): true, text(confirmed, "ref"): true}
	require.Len(t, refs, 3)
	require.NotContains(t, refs, "")
	require.Equal(t, is.Owner, text(confirmed, "ref"), "anna enrolled the sender and confirmed")
	require.Empty(t, w.waits.rows)
	_, err = c.Confirm(ctx, anna, asked.ID)
	require.Equal(t, "deletion_not_found", codeOf(err))

	none, done, err := c.Ask(ctx, ben, is.ID, run, "once more")
	require.NoError(t, err)
	require.Empty(t, none.ID)
	require.Equal(t, got, done, "a stream that is deleted gives its deletion")
}

// An act of one person has no second, and a wish that waited for the stream ends with it.
func TestAsked_ADeletionOfOnePersonEndsTheWish(t *testing.T) {
	w := newWaiting(t)
	run, _ := w.sent(2)
	is := w.sender()
	_, _, err := w.c.Ask(t.Context(), anna, is.ID, run, "a reason")
	require.NoError(t, err)
	_, err = w.c.Delete(t.Context(), ben, is.ID, run, "a reason")
	require.NoError(t, err)
	require.Equal(t, record.Absent, w.stones()[0].Get("second").Kind())
	require.Empty(t, w.waits.rows)
}
