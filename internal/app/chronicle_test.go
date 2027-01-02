package app

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	root "github.com/iRavenIO/vor"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

func (c *fakeChain) of(kind string) (out []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, b := range c.blocks {
		for _, e := range b.Entries {
			if e.Kind == kind {
				out = append(out, string(e.Line))
			}
		}
	}
	return out
}

var formsHash = record.HashOf(root.Forms).String()

func (w *settingWorld) chronicle(version string) *chronicle {
	return newChronicle(w.copy().entered, version, formsHash)
}

func (w *settingWorld) write(t *testing.T, c *chronicle) {
	t.Helper()
	require.NoError(t, c.write(t.Context(), w.chain.follow, w.chain.Append))
}

func writerOf(version string) string {
	return `{"forms":"` + formsHash + `","kind":"writer","version":"` + version + `"}`
}

func alertOf(key, state string) string {
	return `{"key":"` + key + `","kind":"alert","state":"` + state + `"}`
}

// Two copies of one version write one entry. Another version writes its own, and a copy that runs on says nothing again.
func TestChronicle_OneEntryForAVersion(t *testing.T) {
	w := newSettingWorld()
	one, two := w.chronicle("0.7.0"), w.chronicle("0.7.0")
	var both sync.WaitGroup
	for _, c := range []*chronicle{one, two} {
		both.Go(func() { _ = c.write(context.Background(), w.chain.follow, w.chain.Append) })
	}
	both.Wait()
	w.write(t, one)
	w.write(t, two)
	require.Equal(t, []string{writerOf("0.7.0")}, w.chain.of(ledger.KindWriter))

	w.write(t, w.chronicle("0.8.0"))
	w.write(t, one)
	w.write(t, w.chronicle("0.8.0"))
	require.Equal(t, []string{writerOf("0.7.0"), writerOf("0.8.0")}, w.chain.of(ledger.KindWriter))
}

// An alert that rises and ends is two entries, however often it is told and whoever tells it.
func TestChronicle_AnAlertRisesAndEnds(t *testing.T) {
	w := newSettingWorld()
	one, two := w.chronicle("0.7.0"), w.chronicle("0.7.0")
	const off, behind = "vor.clock.off", "vor.index.behind"
	for _, c := range []*chronicle{one, two} {
		c.told(off, ledger.AlertCleared)
		w.write(t, c)
	}
	require.Empty(t, w.chain.of(ledger.KindAlert), "the end of what never rose, as each start tells it")
	for range 3 {
		for _, c := range []*chronicle{one, two} {
			c.told(off, ledger.AlertRaised)
			w.write(t, c)
		}
	}
	one.told(behind, ledger.AlertRaised)
	one.told(off, ledger.AlertCleared)
	w.write(t, one)
	two.told(off, ledger.AlertCleared)
	w.write(t, two)
	require.Equal(t, []string{alertOf(off, "raised"), alertOf(behind, "raised"), alertOf(off, "cleared")}, w.chain.of(ledger.KindAlert))
}

// What happens while the ledger takes nothing is entered afterwards, with its start and its end.
func TestChronicle_WhileTheLedgerIsAway(t *testing.T) {
	w := newSettingWorld()
	c := w.chronicle("0.7.0")
	away := func(context.Context) error { return errors.New("the store is away") }
	const key = "vor.ledger.behind"
	for range 10 {
		c.told(key, ledger.AlertRaised)
		require.Error(t, c.write(t.Context(), away, w.chain.Append))
	}
	c.told(key, ledger.AlertCleared)
	w.write(t, c)
	require.Len(t, w.chain.of(ledger.KindWriter), 1)
	require.Equal(t, []string{alertOf(key, "raised"), alertOf(key, "cleared")}, w.chain.of(ledger.KindAlert))

	// A restore was accepted before the turn was entered: the next chronicle has it.
	c.told("vor.ledger.damaged", ledger.AlertRaised)
	next := w.chronicle("0.7.0")
	next.takeOver(c)
	next.takeOver(nil)
	w.write(t, next)
	require.Contains(t, w.chain.of(ledger.KindAlert), alertOf("vor.ledger.damaged", "raised"))

	// However often it turns, what waits is bounded, and the last state is right.
	for i := range 10 * mostTurns {
		c.told(key, []string{ledger.AlertRaised, ledger.AlertCleared}[i%2])
	}
	c.told(key, ledger.AlertRaised)
	require.LessOrEqual(t, len(c.turns), mostTurns)
	w.write(t, c)
	lines := w.chain.of(ledger.KindAlert)
	require.Equal(t, alertOf(key, "raised"), lines[len(lines)-1])
}

// The judge lets no second entry of the same through. What somebody says of an alert changes nothing.
func TestChronicle_TheJudge(t *testing.T) {
	w := newSettingWorld()
	c := w.chronicle("0.7.0")
	w.write(t, c)
	field := func(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }
	entry := func(members ...record.Member) []ledger.Entry {
		e, err := ledger.NewEntry(record.ObjectValue(members...))
		require.NoError(t, err)
		return []ledger.Entry{e}
	}
	alert := func(state string) []ledger.Entry {
		return entry(field("kind", "alert"), field("key", "vor.clock.off"), field("state", state))
	}
	got := c.entered.Judge([][]ledger.Entry{
		entry(field("kind", "writer"), field("version", "0.7.0"), field("forms", formsHash)),
		entry(field("kind", "writer"), field("version", "0.8.0"), field("forms", formsHash)),
		alert("cleared"), alert("raised"), alert("raised"), alert("cleared"),
		entry(field("kind", "alert"), field("key", "vor.clock.off")),
	})
	for i, ok := range []bool{false, true, false, true, false, true, true} {
		require.Equal(t, ok, got[i] == nil, "call %d", i)
	}
}

// The ledger knows every alert that the code names.
func TestChronicle_TheListOfAlertsIsWhole(t *testing.T) {
	named := regexp.MustCompile(`Alert\s*= "(vor\.[a-z._]+)"`)
	var all []string
	require.NoError(t, filepath.WalkDir("..", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		code, err := os.ReadFile(path)
		for _, found := range named.FindAllStringSubmatch(string(code), -1) {
			all = append(all, found[1])
		}
		return err
	}))
	slices.Sort(all)
	require.Equal(t, slices.Compact(all), ledger.AlertKeys)
}

// The entry of a check is written once, and the alert of it rises and ends with the checks.
func TestChecks_OneEntryForACheck(t *testing.T) {
	w := newSettingWorld()
	c := w.chronicle("0.7.0")
	newest := int64(9)
	entry := func(_ context.Context, through, faults int64) (record.Value, error) {
		return record.ObjectValue(record.Field("kind", record.TextValue("checked")), record.Field("through", record.WholeValue(through)),
			record.Field("faults", record.WholeValue(faults)), record.Field("state", record.TextValue(formsHash))), nil
	}
	is := audits{chronicle: c, entry: entry, follow: w.chain.follow, add: w.chain.Append, newest: func() int64 { return newest }}
	note := func(through, faults int64) domain.CheckNote {
		return domain.CheckNote{V: domain.NoteForm, What: domain.NoteChecked, Through: through, Faults: faults}
	}
	for _, n := range []domain.CheckNote{note(3, 0), note(3, 0), note(5, 2), note(3, 0), note(7, 0), note(10, 0), note(0, 0), note(8, -1), {Through: 8}} {
		require.NoError(t, is.note(t.Context(), n))
		w.write(t, c)
	}
	require.Len(t, w.chain.of(ledger.KindChecked), 3)
	require.Equal(t, []string{alertOf("vor.check.failed", "raised"), alertOf("vor.check.failed", "cleared")}, w.chain.of(ledger.KindAlert))

	is.follow = func(context.Context) error { return errors.New("the store is away") }
	require.Error(t, is.note(t.Context(), note(8, 0)), "the queue gives it again")
}
