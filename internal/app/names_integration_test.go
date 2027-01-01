//go:build integration

package app

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/vor/internal/heimdall"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/persons"
	"github.com/iRavenIO/vor/internal/store"
)

// The name of an opening comes from Heimdall, here a stand-in, over the real stores and the real ledger.
func TestNames_HeimdallAwayAndBack(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	objects := s.emptied(t)
	p := s.inside(t)
	keys, err := p.openKeys(t.Context())
	require.NoError(t, err)
	alerts := &alerted{on: map[string]any{}}
	reader := ledger.Reader{Objects: objects, Keys: p.epochKeys}
	ctx, stop := context.WithCancel(context.Background())
	var running sync.WaitGroup
	t.Cleanup(func() { stop(); running.Wait() })

	var away atomic.Bool
	var asked atomic.Int64
	const key = "a-key-of-the-test"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Add(1)
		switch {
		case away.Load():
			w.WriteHeader(http.StatusServiceUnavailable)
		case r.Header.Get("Authorization") != "Bearer "+key:
			w.WriteHeader(http.StatusUnauthorized)
		case r.URL.Path == "/heimdall/v1/users/"+anna.ID:
			_, _ = w.Write([]byte(`{"id":"` + anna.ID + `","display_name":"` + anna.Name + `"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	names := named{&heimdall.Client{Base: server.URL, Key: func(context.Context) ([]byte, error) { return []byte(key), nil }}}

	one := func() *persons.Persons {
		l := ledger.New(ledger.Options{Reader: reader, Marks: &store.Marks{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}},
			Alerts: alerts, Queue: s.stack.Queue(), Clock: clock.System{}, Epoch: keys.epoch, Signers: keys.signers, Tenant: s.stack.Tenant,
			Origin: "https://vor.test", Gather: func() time.Duration { return 20 * time.Millisecond }})
		running.Go(func() { l.Run(ctx) })
		return persons.New(persons.Options{Objects: objects, Sealer: p.sealer, Rows: &store.Persons{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}},
			Chain: reader, Ledger: l, Alerts: alerts, Clock: clock.System{}, Tenant: s.stack.Tenant, Names: names})
	}
	who := persons.Person{ID: anna.ID, Kind: anna.Kind}
	// An act with nothing but its person: the ledger takes it when a commitment is due, and refuses it as empty when not.
	acts := func(c *persons.Persons) string {
		var ref string
		_, err := c.Append(ctx, []persons.Person{who}, func(r []string) ([]record.Value, error) { ref = r[0]; return nil, nil })
		if err != nil {
			require.ErrorIs(t, err, ledger.ErrRefused)
		}
		require.NotEmpty(t, ref)
		return ref
	}
	// opened gives the person of each commitment, in the order of the ledger.
	opened := func(c *persons.Persons, ref string) (out []persons.Person) {
		require.NoError(t, reader.Blocks(t.Context(), 0, func(b *ledger.Block) error {
			for _, e := range b.Entries {
				if e.Kind != ledger.KindPerson {
					continue
				}
				require.NotContains(t, string(e.Line), "Anna")
				commit, _ := e.Value.Get("commit").Text()
				got, err := c.Open(t.Context(), ref, commit)
				require.NoError(t, err)
				out = append(out, got)
			}
			return nil
		}))
		return out
	}

	// Heimdall is away: the act succeeds, and its opening has no name.
	away.Store(true)
	first, second := one(), one()
	ref := acts(first)
	require.Equal(t, []persons.Person{who}, opened(first, ref))
	require.EqualValues(t, 1, asked.Load())

	// Heimdall is back. Two copies fill in at once: one reference, and an opening for each commitment.
	away.Store(false)
	var both sync.WaitGroup
	faults := make([]error, 2)
	for i, c := range []*persons.Persons{first, second} {
		both.Go(func() { faults[i] = c.Sweep(ctx) })
	}
	both.Wait()
	require.NoError(t, faults[0])
	require.NoError(t, faults[1])
	all := opened(second, ref)
	require.GreaterOrEqual(t, len(all), 2)
	require.Equal(t, who, all[0])
	require.Equal(t, anna, all[len(all)-1])

	// Whose name is known is not asked for again.
	before := asked.Load()
	require.Equal(t, ref, acts(first))
	require.Equal(t, ref, acts(second))
	require.NoError(t, first.Sweep(ctx))
	require.Equal(t, before, asked.Load())
	require.Len(t, opened(first, ref), len(all))
	for name, data := range openings(t, objects) {
		require.NotContains(t, name+string(data), "Anna", "the name lies sealed")
	}
	require.Empty(t, alerts.on)

	// The program of this installation has no service key: it asks nobody and says that the name may come later.
	_, err = p.names().Name(t.Context(), who)
	require.Error(t, err)
	require.NotErrorIs(t, err, persons.ErrNoName)
	require.Equal(t, before, asked.Load())
}
