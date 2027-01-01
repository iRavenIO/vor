//go:build integration

package app

import (
	"bytes"
	"context"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/persons"
	"github.com/iRavenIO/vor/internal/store"
)

var anna = persons.Person{ID: "usr_01kdhs8c4e2v7m9qxw3tzr5b6n", Kind: persons.KindPerson, Name: "Anna Smith"}

// alerted keeps the alerts that are on.
type alerted struct {
	mu   sync.Mutex
	on   map[string]any
	seen []string
}

func (a *alerted) Raise(_ context.Context, key string, data map[string]any) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.on[key] = data["refs"]
	a.seen = append(a.seen, key)
	return nil
}

func (a *alerted) Clear(_ context.Context, key string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.on, key)
	return nil
}

// emptied gives Vör's part of the object store, which is emptied at the end.
func (s *setup) emptied(t *testing.T) *blob.Store {
	t.Helper()
	objects := s.stack.Blob(product)
	t.Cleanup(func() {
		all, err := objects.List(context.Background(), "", "")
		require.NoError(t, err)
		for _, o := range all {
			require.NoError(t, objects.Delete(context.Background(), o.Key))
		}
	})
	return objects
}

func openings(t *testing.T, objects *blob.Store) map[string][]byte {
	t.Helper()
	all, err := objects.List(t.Context(), "who/", "")
	require.NoError(t, err)
	out := map[string][]byte{}
	for _, o := range all {
		body, err := objects.Get(t.Context(), o.Key)
		require.NoError(t, err)
		out[o.Key], err = io.ReadAll(body)
		require.NoError(t, err)
		require.NoError(t, body.Close())
	}
	return out
}

func TestPersons_TwoCopiesAndTheRealLedger(t *testing.T) {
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
	queue := s.stack.Queue()
	one := func() *persons.Persons {
		l := ledger.New(ledger.Options{Reader: reader, Marks: &store.Marks{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}},
			Alerts: alerts, Queue: queue, Clock: clock.System{}, Epoch: keys.epoch, Signers: keys.signers, Tenant: s.stack.Tenant,
			Origin: "https://vor.test", Gather: func() time.Duration { return 20 * time.Millisecond }})
		running.Go(func() { l.Run(ctx) })
		return persons.New(persons.Options{Objects: objects, Sealer: p.sealer, Rows: &store.Persons{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}},
			Chain: reader, Ledger: l, Alerts: alerts, Clock: clock.System{}, Tenant: s.stack.Tenant})
	}
	copies := []*persons.Persons{one(), one()}
	refs, faults := make([]string, 2), make([]error, 2)
	var both sync.WaitGroup
	for i, c := range copies {
		both.Go(func() {
			_, faults[i] = c.Append(ctx, []persons.Person{anna}, func(r []string) ([]record.Value, error) { refs[i] = r[0]; return nil, nil })
			// The entry of the other copy may have been there already. Then there is nothing to write.
			if faults[i] != nil && refs[i] != "" && strings.Contains(faults[i].Error(), "there are none") {
				faults[i] = nil
			}
		})
	}
	both.Wait()
	require.NoError(t, faults[0])
	require.NoError(t, faults[1])
	require.Equal(t, refs[0], refs[1])

	_, err = copies[0].Append(ctx, []persons.Person{anna}, func([]string) ([]record.Value, error) { return nil, nil })
	require.ErrorIs(t, err, ledger.ErrRefused, "the second act needs no commitment")
	count := 0
	require.NoError(t, reader.Blocks(t.Context(), 0, func(b *ledger.Block) error {
		for _, e := range b.Entries {
			if e.Kind != ledger.KindPerson {
				continue
			}
			count++
			commit, _ := e.Value.Get("commit").Text()
			got, err := copies[1].Open(t.Context(), refs[0], commit)
			require.NoError(t, err)
			require.Equal(t, anna, got)
			require.NotContains(t, string(e.Line), "Anna")
		}
		return nil
	}))
	require.Positive(t, count)
	require.LessOrEqual(t, count, 2)
	require.NoError(t, copies[0].Sweep(t.Context()))
	require.Empty(t, alerts.on)
}

// entries stands in for the ledger: no part of Vör writes a tombstone yet.
type entries struct {
	mu     sync.Mutex
	blocks [][]ledger.Entry
}

func (c *entries) Append(_ context.Context, values ...record.Value) (*ledger.Receipt, error) {
	var block []ledger.Entry
	for _, v := range values {
		e, err := ledger.NewEntry(v)
		if err != nil {
			return nil, err
		}
		block = append(block, e)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.blocks = append(c.blocks, block)
	return &ledger.Receipt{}, nil
}

func (c *entries) Blocks(_ context.Context, n int64, each func(b *ledger.Block) error) error {
	c.mu.Lock()
	blocks := slices.Clone(c.blocks)
	c.mu.Unlock()
	for i := n; i < int64(len(blocks)); i++ {
		if err := each(&ledger.Block{Header: ledger.Header{N: i + 1}, Entries: blocks[i]}); err != nil {
			return err
		}
	}
	return nil
}

func (c *entries) Block(_ context.Context, n int64) (*ledger.Block, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return &ledger.Block{Header: ledger.Header{N: n}, Entries: c.blocks[n-1]}, nil
}

func TestPersons_AnErasureHoldsWhenOlderCopiesArePutBack(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	objects := s.emptied(t)
	p := s.inside(t)
	alerts := &alerted{on: map[string]any{}}
	chain := &entries{}
	who := persons.New(persons.Options{Objects: objects, Sealer: p.sealer, Rows: &store.Persons{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}},
		Chain: chain, Ledger: chain, Alerts: alerts, Clock: clock.System{}, Tenant: s.stack.Tenant})
	acts := func() (ref string) {
		t.Helper()
		_, err := who.Append(t.Context(), []persons.Person{anna}, func(refs []string) ([]record.Value, error) {
			ref = refs[0]
			return []record.Value{record.ObjectValue(record.Field("kind", record.TextValue("act")), record.Field("ref", record.TextValue(ref)))}, nil
		})
		require.NoError(t, err)
		return ref
	}
	ref := acts()
	require.Equal(t, ref, acts())
	stored := openings(t, objects)
	require.Len(t, stored, 1)
	const row = "SELECT lookup || ' ' || ref FROM vor_person_lookup"
	lookup, _, _ := strings.Cut(s.read(t, row)[0], " ")
	var before int64
	require.NoError(t, s.db.QueryOne(t.Context(), rq.Weak, rq.Stmt{SQL: "SELECT applied FROM vor_person_applied"}, &before))

	_, err := chain.Append(t.Context(), record.ObjectValue(record.Field("kind", record.TextValue("tombstone")), record.Field("ref", record.TextValue(ref))))
	require.NoError(t, err)
	require.NoError(t, who.Erase(t.Context(), ref))
	require.Empty(t, openings(t, objects))
	require.Empty(t, s.read(t, row))

	putBack := func() {
		t.Helper()
		for key, data := range stored {
			_, err := objects.PutIfAbsent(t.Context(), key, bytes.NewReader(data), int64(len(data)))
			require.NoError(t, err)
		}
		_, err := s.db.Exec(t.Context(), rq.Stmt{SQL: "DELETE FROM vor_person_erased"}, rq.Stmt{SQL: "DELETE FROM vor_person_lookup"},
			rq.Stmt{SQL: "INSERT INTO vor_person_lookup (ref, lookup, current, tenant_id, created_at, updated_at) VALUES (?, ?, 1, ?, 0, 0)",
				Args: []any{ref, lookup, s.stack.Tenant}}, rq.Stmt{SQL: "UPDATE vor_person_applied SET applied = ?", Args: []any{before}})
		require.NoError(t, err)
	}
	putBack()
	require.NoError(t, who.Sweep(t.Context()))
	require.Empty(t, openings(t, objects))
	require.Empty(t, s.read(t, row))

	putBack()
	again := acts()
	require.NotEqual(t, ref, again)
	require.NoError(t, who.Sweep(t.Context()))
	require.Equal(t, []string{lookup + " " + again}, s.read(t, row))
	require.Empty(t, alerts.on)

	for key := range openings(t, objects) {
		require.Contains(t, key, again)
		require.NoError(t, objects.Delete(t.Context(), key))
	}
	require.NoError(t, who.Sweep(t.Context()))
	require.Equal(t, map[string]any{persons.MissingAlert: []string{again}}, alerts.on)

}

func TestPersons_TheTables(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	rows := &store.Persons{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}}
	one, two := domain.Commitment{Ref: "a", Commit: "one", Block: 2, Place: 1}, domain.Commitment{Ref: "a", Commit: "two", Block: 2, Place: 10}
	apply := func(from, n int64, want bool, c []domain.Commitment, e ...domain.Erased) {
		t.Helper()
		ok, err := rows.Apply(t.Context(), from, n, c, e)
		require.NoError(t, err)
		require.Equal(t, want, ok)
	}
	of := func(ref string) ([]domain.Commitment, int64) {
		t.Helper()
		list, block, err := rows.Of(t.Context(), ref)
		require.NoError(t, err)
		return list, block
	}
	apply(3, 5, false, []domain.Commitment{two, one})
	list, _ := of("a")
	require.Empty(t, list)
	apply(0, 5, true, []domain.Commitment{two, one})
	list, block := of("a")
	require.Equal(t, []domain.Commitment{one, two}, list)
	require.Zero(t, block)
	untied, err := rows.Untied(t.Context())
	require.NoError(t, err)
	require.Equal(t, []string{"a"}, untied)

	ref, err := rows.Tie(t.Context(), "lookup", "a")
	require.NoError(t, err)
	require.Equal(t, "a", ref)
	ref, err = rows.Tie(t.Context(), "lookup", "b")
	require.NoError(t, err)
	require.Equal(t, "a", ref)

	untied, err = rows.Untied(t.Context())
	require.NoError(t, err)
	require.Empty(t, untied)
	require.NoError(t, rows.TieAgain(t.Context(), "lookup", "z"))
	ref, err = rows.Tie(t.Context(), "lookup", "b")
	require.NoError(t, err)
	require.Equal(t, "a", ref, "the other one is not current")
	same, err := rows.Same(t.Context(), "z")
	require.NoError(t, err)
	require.Equal(t, []string{"a", "z"}, same)
	require.NoError(t, rows.TieAgain(t.Context(), "free", "y"))
	ref, err = rows.Tie(t.Context(), "free", "b")
	require.NoError(t, err)
	require.Equal(t, "y", ref)

	apply(0, 7, false, []domain.Commitment{{Ref: "c", Commit: "x", Block: 6}}, domain.Erased{Ref: "a", Block: 6})
	list, _ = of("c")
	require.Empty(t, list, "nothing is written from another block")
	_, block = of("a")
	require.Zero(t, block)
	n, err := rows.Applied(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 5, n)

	// The first one again in a later block, and an older one late.
	one.Block, one.Place = 6, 0
	apply(5, 6, true, []domain.Commitment{one})
	require.NoError(t, rows.Add(t.Context(), []domain.Commitment{{Ref: "a", Commit: "one", Block: 1}}))
	list, _ = of("a")
	require.Equal(t, []domain.Commitment{two, one}, list)

	apply(6, 8, true, nil, domain.Erased{Ref: "a", Block: 8})
	tied, err := rows.Tied(t.Context())
	require.NoError(t, err)
	require.Empty(t, tied)
	_, err = rows.Tie(t.Context(), "lookup", "a")
	require.NoError(t, err)
	tied, err = rows.Tied(t.Context())
	require.NoError(t, err)
	require.Equal(t, map[string]int64{"a": 8}, tied)
	require.NoError(t, rows.Untie(t.Context(), "a"))
	// A reference with a tombstone gets no row again, whether its person has another reference or not.
	require.NoError(t, rows.TieAgain(t.Context(), "lookup", "a"))
	require.NoError(t, rows.TieAgain(t.Context(), "new", "a"))
	tied, err = rows.Tied(t.Context())
	require.NoError(t, err)
	require.Empty(t, tied)
	ref, err = rows.Tie(t.Context(), "new", "n")
	require.NoError(t, err)
	require.Equal(t, "n", ref, "the lookup is free")
	require.NoError(t, rows.NotErased(t.Context(), "a", 7))
	_, block = of("a")
	require.EqualValues(t, 8, block)
	require.NoError(t, rows.NotErased(t.Context(), "a", 8))
	erased, err := rows.Erased(t.Context())
	require.NoError(t, err)
	require.Empty(t, erased)
	all, err := rows.Commitments(t.Context())
	require.NoError(t, err)
	require.Len(t, all, 2)
}
