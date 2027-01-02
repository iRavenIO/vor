package app

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/queue"
	root "github.com/iRavenIO/vor"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/persons"
)

const keepDays = "vor.backup.keep_days"

// enteredTable does what store.Settings does.
type enteredTable struct {
	mu   sync.Mutex
	rows map[string]domain.Entered
	down bool
}

func (r *enteredTable) Entered(context.Context) (map[string]domain.Entered, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.down {
		return nil, errors.New("the database is away")
	}
	out := map[string]domain.Entered{}
	for name, e := range r.rows {
		out[name] = e
	}
	return out, nil
}

func (r *enteredTable) Enter(_ context.Context, name string, e domain.Entered) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.down {
		return errors.New("the database is away")
	}
	if e.Block > r.rows[name].Block {
		r.rows[name] = e
	}
	return nil
}

// fakeChain is a ledger of one entry to a block, which every copy that is given to it judges and sees.
type fakeChain struct {
	mu     sync.Mutex
	blocks []*ledger.Block
	copies []*entered
}

func (c *fakeChain) Append(ctx context.Context, values ...record.Value) (*ledger.Receipt, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var entries []ledger.Entry
	for _, v := range values {
		e, err := ledger.NewEntry(v)
		if err != nil {
			return nil, err
		}
		if !e.Known() {
			return nil, fmt.Errorf("%w: %s", ledger.ErrRefused, e.Line)
		}
		entries = append(entries, e)
	}
	// The copy that writes judges, as the ledger does under its lock, after it saw every block.
	if err := c.copies[0].Judge([][]ledger.Entry{entries})[0]; err != nil {
		return nil, fmt.Errorf("%w: %w", ledger.ErrDropped, err)
	}
	c.blocks = append(c.blocks, &ledger.Block{N: int64(len(c.blocks) + 1), Entries: entries})
	return &ledger.Receipt{Block: int64(len(c.blocks))}, c.seen(ctx)
}

func (c *fakeChain) seen(ctx context.Context) error {
	for _, e := range c.copies {
		for _, b := range c.blocks {
			if err := e.Seen(ctx, b); err != nil {
				return err
			}
		}
	}
	return nil
}

// follow lets every copy see every block.
func (c *fakeChain) follow(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.seen(ctx)
}

// Append of persons: the person gets a reference, which is all that the entry holds of them.
func (c *fakeChain) people() fakePeople { return fakePeople{c} }

type fakePeople struct{ c *fakeChain }

func (p fakePeople) Append(ctx context.Context, people []persons.Person, entries func(refs []string) ([]record.Value, error)) (*ledger.Receipt, error) {
	values, err := entries([]string{"vp_0123456789abcdefghjkmnpqrs"})
	if err != nil {
		return nil, err
	}
	return p.c.Append(ctx, values...)
}

func (c *fakeChain) settings() (out []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, b := range c.blocks {
		for _, e := range b.Entries {
			if e.Kind == ledger.KindSetting {
				out = append(out, string(e.Line))
			}
		}
	}
	return out
}

type settingWorld struct {
	table *enteredTable
	chain *fakeChain
	now   int64
}

func (w *settingWorld) copy() entering {
	e := newEntered(w.table, func(string) string { return "35" })
	w.chain.copies = append([]*entered{e}, w.chain.copies...)
	return entering{entered: e, follow: w.chain.follow, names: []string{keepDays},
		current: func(context.Context, string) (string, bool) { return written(w.now), true }, append: w.chain.Append, people: w.chain.people()}
}

// newSettingWorld begins with a ledger of one block, as every ledger that runs has.
func newSettingWorld() *settingWorld {
	first, _ := ledger.NewEntry(record.ObjectValue(record.Field("kind", record.TextValue("idle"))))
	return &settingWorld{table: &enteredTable{rows: map[string]domain.Entered{}}, now: 35,
		chain: &fakeChain{blocks: []*ledger.Block{{N: 1, Entries: []ledger.Entry{first}}}}}
}

func entryOf(before, after int64, by string) string {
	return fmt.Sprintf(`{"by":%s,"kind":"setting","name":"vor.backup.keep_days","new":%d,"old":%d}`, by, after, before)
}

const bySystem = `{"kind":"system"}`

// A change is one entry with the old and the new value, whoever of several copies sees it, and after a time without any.
func TestSetting_AChangeIsEnteredOnce(t *testing.T) {
	w := newSettingWorld()
	one, two := w.copy(), w.copy()
	ctx := t.Context()
	// The ledger is empty: it has the default, and nothing is entered.
	one.enter(ctx)
	two.enter(ctx)
	require.Empty(t, w.chain.settings())

	w.now = 40
	one.enter(ctx)
	two.enter(ctx)
	one.enter(ctx)
	require.Equal(t, []string{entryOf(35, 40, bySystem)}, w.chain.settings())
	require.Equal(t, domain.Entered{Value: "40", Block: 2}, w.table.rows[keepDays])

	// Both copies see the change at once.
	w.now = 50
	var both sync.WaitGroup
	for _, c := range []entering{one, two} {
		both.Go(func() { c.enter(ctx) })
	}
	both.Wait()
	require.Equal(t, []string{entryOf(35, 40, bySystem), entryOf(40, 50, bySystem)}, w.chain.settings())

	// No copy runs while the owner changes it twice. The next copy starts from the rows and enters what it finds.
	w.chain.copies = nil
	w.now = 7
	three := w.copy()
	three.enter(ctx)
	three.enter(ctx)
	require.Equal(t, []string{entryOf(35, 40, bySystem), entryOf(40, 50, bySystem), entryOf(50, 7, bySystem)}, w.chain.settings())

	// Back at the default: that is a change too.
	w.now = 35
	three.enter(ctx)
	require.Len(t, w.chain.settings(), 4)
	require.Equal(t, entryOf(7, 35, bySystem), w.chain.settings()[3])
}

// Who changed it is in the entry when Odin told this copy, as a reference. A key, a program and an unknown name are not.
func TestSetting_WhoChangedIt(t *testing.T) {
	w := newSettingWorld()
	c := w.copy()
	ctx := t.Context()
	told := func(name, kind, id string) {
		c.entered.hear(queue.Message{Actor: &queue.Actor{Kind: kind, ID: id}, Data: []byte(`{"name":"` + name + `","version":3}`)})
	}
	told(keepDays, "user", "usr_anna")
	w.now = 40
	c.enter(ctx)
	require.Equal(t, []string{entryOf(35, 40, `{"kind":"person","ref":"vp_0123456789abcdefghjkmnpqrs"}`)}, w.chain.settings())
	require.NotContains(t, w.chain.settings()[0], "anna")

	// The one who changed it last time did not change it this time.
	w.now = 41
	c.enter(ctx)
	require.Equal(t, entryOf(40, 41, bySystem), w.chain.settings()[1])

	for _, by := range [][2]string{{"internal", ""}, {"key", "usr_anna"}, {"user", ""}} {
		told(keepDays, by[0], by[1])
		w.now++
		c.enter(ctx)
		require.Contains(t, w.chain.settings()[len(w.chain.settings())-1], bySystem, by[0])
	}
	// Another setting changes: nothing is entered, and nobody is noted for it.
	n := len(w.chain.settings())
	told("vor.other", "user", "usr_ben")
	c.enter(ctx)
	require.Len(t, w.chain.settings(), n)
	c.entered.hear(queue.Message{Data: []byte(`{"name":"` + keepDays + `"}`)})
	c.entered.hear(queue.Message{Actor: &queue.Actor{Kind: "user", ID: "usr_ben"}, Data: []byte(`no json`)})
	_, heard := c.entered.who(keepDays)
	require.False(t, heard)
}

// The judge lets through only an entry that begins at the value of the ledger, and nothing before the rows were read.
func TestSetting_TheJudge(t *testing.T) {
	w := newSettingWorld()
	c := w.copy()
	entry := func(name string, before, after int64) []ledger.Entry {
		e, err := ledger.NewEntry(settingEntry(name, written(before), written(after), record.ObjectValue(record.Field("kind", record.TextValue("system")))))
		require.NoError(t, err)
		return []ledger.Entry{e}
	}
	other, err := ledger.NewEntry(record.ObjectValue(record.Field("kind", record.TextValue("idle"))))
	require.NoError(t, err)
	require.Error(t, c.entered.Judge([][]ledger.Entry{entry(keepDays, 35, 40)})[0], "nothing was seen yet")
	require.NoError(t, c.entered.Judge([][]ledger.Entry{{other}})[0], "other kinds are not its business")

	w.table.down = true
	require.Error(t, c.entered.Seen(t.Context(), &ledger.Block{N: 1}), "a block is not taken up while the rows cannot be read")
	w.table.down = false
	require.NoError(t, c.entered.Seen(t.Context(), &ledger.Block{N: 1}))
	got := c.entered.Judge([][]ledger.Entry{entry(keepDays, 35, 40), entry(keepDays, 35, 40), entry(keepDays, 40, 41), entry(keepDays, 41, 41),
		entry(keepDays, 30, 41), entry("vor.other", 24, 25), {other}})
	for i, ok := range []bool{true, false, true, false, false, false, true} {
		require.Equal(t, ok, got[i] == nil, "call %d", i)
	}
	// What was judged is not yet what the ledger has.
	value, loaded := c.entered.value(keepDays)
	require.True(t, loaded)
	require.Equal(t, "35", value)

	// A block that was seen twice, and an older one after a newer one, change nothing.
	block := func(n, before, after int64) *ledger.Block {
		return &ledger.Block{N: n, Entries: entry(keepDays, before, after)}
	}
	require.NoError(t, c.entered.Seen(t.Context(), block(5, 35, 40)))
	require.NoError(t, c.entered.Seen(t.Context(), block(5, 35, 40)))
	require.NoError(t, c.entered.Seen(t.Context(), block(3, 20, 35)))
	value, _ = c.entered.value(keepDays)
	require.Equal(t, "40", value)
	require.Equal(t, domain.Entered{Value: "40", Block: 5}, w.table.rows[keepDays])
	w.table.down = true
	require.Error(t, c.entered.Seen(t.Context(), block(6, 40, 50)))
	value, _ = c.entered.value(keepDays)
	require.Equal(t, "40", value, "a block whose row could not be written is not taken up")
}

// Two changes in one block: the later one counts.
func TestSetting_TwoChangesInOneBlock(t *testing.T) {
	w := newSettingWorld()
	c := w.copy()
	var entries []ledger.Entry
	for _, of := range [][2]string{{"35", "40"}, {"40", "50"}} {
		e, err := ledger.NewEntry(settingEntry(keepDays, of[0], of[1], record.ObjectValue(record.Field("kind", record.TextValue("system")))))
		require.NoError(t, err)
		entries = append(entries, e)
	}
	require.NoError(t, c.entered.Seen(t.Context(), &ledger.Block{N: 2, Entries: entries}))
	value, _ := c.entered.value(keepDays)
	require.Equal(t, "50", value)
	require.Equal(t, domain.Entered{Value: "50", Block: 2}, w.table.rows[keepDays])
}

// Every setting of Vör is on the list of the ledger, each with a value that an entry takes.
func TestSetting_TheListIsWhole(t *testing.T) {
	var all []string
	for name, d := range root.Settings().Defs() {
		if !strings.HasPrefix(name, "vor.") {
			continue
		}
		all = append(all, name)
		e, err := ledger.NewEntry(settingEntry(name, written(d.Default), written("another"), record.ObjectValue(record.Field("kind", record.TextValue("system")))))
		require.NoError(t, err)
		require.True(t, e.Known(), name)
	}
	slices.Sort(all)
	require.Equal(t, all, ledger.Settings)
}

// What is no number is a hash, and nothing of it can be read in the ledger.
func TestSetting_HowItIsWritten(t *testing.T) {
	require.Equal(t, []string{"7", "1", "0", "0"}, []string{written(7), written(true), written(false), written(nil)})
	for _, value := range []any{"https://time.example.org", "", []string{"time.example.org"}, []string{}} {
		_, ok := record.ParseHash(written(value))
		require.True(t, ok, value)
	}
	require.Equal(t, written([]string{}), written([]string(nil)))
	require.NotEqual(t, written([]string{"a", "b"}), written([]string{"b", "a"}))
}
