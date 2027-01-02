//go:build integration

package app

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/store"
)

// changes gives the entries "setting" of the ledger, in order.
func (s *sending) changes(t *testing.T) (out []string) {
	t.Helper()
	require.NoError(t, s.reader.Blocks(t.Context(), 0, func(b *ledger.Block) error {
		for _, e := range b.Entries {
			if e.Kind == ledger.KindSetting {
				out = append(out, string(e.Line))
			}
		}
		return nil
	}))
	return out
}

// With two copies on the real ledger a change is one entry. A change while no copy runs is entered by the next one.
func TestSetting_OneEntryForAChange(t *testing.T) {
	s := prepare(t).sending(t)
	var now atomic.Int64
	now.Store(35)
	of := func(c *sendingCopy) entering {
		return entering{entered: c.settings, follow: c.ledger.Follow, names: []string{keepDays},
			current: func(context.Context, string) (string, bool) { return written(now.Load()), true },
			append:  c.ledger.Append, people: c.people}
	}
	both := func(copies ...*sendingCopy) {
		var all sync.WaitGroup
		for _, c := range copies {
			all.Go(func() { of(c).enter(context.Background()) })
		}
		all.Wait()
	}
	one, two := s.copy(t), s.copy(t)
	both(one, two)
	require.Empty(t, s.changes(t), "the ledger has the default")

	now.Store(40)
	both(one, two)
	both(one, two)
	require.Equal(t, []string{entryOf(35, 40, bySystem)}, s.changes(t))

	// Odin told one copy who changed it. The entry has a reference, and the ledger never has the id.
	anna := ids.New("usr")
	two.settings.hear(queue.Message{Actor: &queue.Actor{Kind: "user", ID: anna}, Data: []byte(`{"name":"` + keepDays + `","version":2}`)})
	now.Store(45)
	of(two).enter(t.Context())
	both(one, two)
	changes := s.changes(t)
	require.Len(t, changes, 2)
	require.Regexp(t, `^\{"by":\{"kind":"person","ref":"vp_[0-9a-z]{26}"\},"kind":"setting","name":"vor.backup.keep_days","new":45,"old":40\}$`, changes[1])
	_, text := s.acts(t)
	require.NotContains(t, text, anna)

	// No copy runs, and the value changes twice.
	one.stop()
	two.stop()
	now.Store(90)
	now.Store(50)
	three := s.copy(t)
	of(three).enter(t.Context())
	of(three).enter(t.Context())
	changes = s.changes(t)
	require.Len(t, changes, 3)
	require.Equal(t, entryOf(45, 50, bySystem), changes[2])
	require.Equal(t, []string{keepDays + " 50"}, s.read(t, "SELECT about || ' ' || value FROM vor_entered"))
}

// The rows keep the newest entry of each setting: an older block changes nothing.
func TestSetting_TheRows(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	rows := &store.Settings{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}}
	have, err := rows.Entered(t.Context())
	require.NoError(t, err)
	require.Empty(t, have)
	for _, e := range []domain.Entered{{Value: "40", Block: 5}, {Value: "50", Block: 9}, {Value: "45", Block: 7}, {Value: "60", Block: 9}} {
		require.NoError(t, rows.Enter(t.Context(), keepDays, e))
	}
	require.NoError(t, rows.Enter(t.Context(), "other", domain.Entered{Value: "1", Block: 2}))
	have, err = rows.Entered(t.Context())
	require.NoError(t, err)
	require.Equal(t, map[string]domain.Entered{keepDays: {Value: "50", Block: 9}, "other": {Value: "1", Block: 2}}, have)
	other := &store.Settings{DB: s.db, Tenant: "tnt_other", Clock: clock.System{}}
	have, err = other.Entered(t.Context())
	require.NoError(t, err)
	require.Empty(t, have, "another tenant has its own rows")
}
