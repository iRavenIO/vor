package persons

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/vor/internal/ledger"
)

// directory stands in for Heimdall.
type directory struct {
	mu    sync.Mutex
	names map[who]string
	away  bool
	asked []who
	// during, when set, runs once while a name is asked for.
	during func()
}

func (d *directory) Name(_ context.Context, p Person) (string, error) {
	d.mu.Lock()
	d.asked = append(d.asked, p.who())
	during := d.during
	d.during = nil
	away, name, ok := d.away, d.names[p.who()], false
	_, ok = d.names[p.who()]
	d.mu.Unlock()
	if p.Name != "" {
		return "", errors.New("a name was sent along")
	}
	if during != nil {
		during()
	}
	switch {
	case away:
		return "", errors.New("nobody answers")
	case !ok:
		return "", ErrNoName
	}
	return name, nil
}

func (d *directory) count() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.asked)
}

var (
	// who an act names: the caller that Vör sees has no name.
	annaActs  = Person{ID: anna.ID, Kind: anna.Kind}
	robotActs = Person{ID: robot.ID, Kind: robot.Kind}
)

func (w *world) named() (*directory, func() *Persons) {
	d := &directory{names: map[who]string{anna.who(): anna.Name, robot.who(): robot.Name}}
	return d, func() *Persons {
		s := w.copy()
		s.o.Names = d
		return s
	}
}

// openings gives the person of each commitment of a reference, in the order of the ledger.
func (w *world) openings(s *Persons, ref string) (out []Person) {
	w.t.Helper()
	refs, commits := commitsOf(w.chain.of(ledger.KindPerson))
	for i, commit := range commits {
		if refs[i] != ref {
			continue
		}
		p, err := s.Open(w.t.Context(), ref, commit)
		require.NoError(w.t, err)
		out = append(out, p)
	}
	return out
}

func TestNames_TheFirstActAsksOnce(t *testing.T) {
	w := newWorld(t)
	d, copyOf := w.named()
	s := copyOf()
	ref := w.acts(s, annaActs)
	require.Equal(t, []who{anna.who()}, d.asked)
	require.Equal(t, []Person{anna}, w.openings(s, ref), "the opening holds the name of the day")

	// Whose name is known is not asked for again, by this copy or by another, in an act or in a sweep.
	require.Equal(t, ref, w.acts(s, annaActs))
	require.Equal(t, ref, w.acts(copyOf(), annaActs))
	require.NoError(t, s.Sweep(t.Context()))
	require.NoError(t, copyOf().Sweep(t.Context()))
	require.Equal(t, 1, d.count())
	require.Len(t, w.openings(s, ref), 1)
	// Another name in Heimdall later makes no new opening: the opening says the name of the day of the act.
	d.names[anna.who()] = "Anna Jones"
	require.Equal(t, ref, w.acts(s, annaActs))
	require.Equal(t, []Person{anna}, w.openings(s, ref))
	require.Equal(t, 1, d.count())

	// A key is asked for as a key.
	robots := w.acts(s, robotActs)
	require.Equal(t, []who{anna.who(), robot.who()}, d.asked)
	require.Equal(t, []Person{robot}, w.openings(s, robots))

	// The name is in the sealed opening and nowhere else.
	for _, name := range []string{anna.Name, robot.Name, "Anna", "Nightly"} {
		require.NotContains(t, w.chain.text(), name)
		require.NotContains(t, strings.Join(w.objects.names(), " "), name)
		for _, o := range w.objects.objects {
			require.NotContains(t, string(o.data), name)
		}
		for key, refs := range w.alerts.on {
			require.NotContains(t, key+strings.Join(refs, " "), name)
		}
	}
}

func TestNames_HeimdallIsAway(t *testing.T) {
	w := newWorld(t)
	d, copyOf := w.named()
	s := copyOf()
	d.away = true
	// The act does not wait: its opening has no name.
	ref := w.acts(s, annaActs)
	require.Equal(t, 1, d.count())
	require.Equal(t, []Person{annaActs}, w.openings(s, ref))
	// A second act asks nothing. The pass of each minute asks, and stops at the first that nobody answers.
	require.Equal(t, ref, w.acts(s, annaActs))
	robots := w.acts(s, robotActs)
	require.Equal(t, 2, d.count())
	require.NoError(t, s.Sweep(t.Context()))
	require.Equal(t, 3, d.count())
	require.Len(t, w.chain.of(ledger.KindPerson), 2)

	// Heimdall is back: each gets a new opening with the name, and one more commitment of the same reference. The older
	// opening stays what it was.
	d.away = false
	require.NoError(t, s.Sweep(t.Context()))
	require.Equal(t, []Person{annaActs, anna}, w.openings(s, ref))
	require.Equal(t, []Person{robotActs, robot}, w.openings(s, robots))
	require.Equal(t, 5, d.count())
	refs, _ := commitsOf(w.chain.of(ledger.KindPerson))
	require.ElementsMatch(t, []string{ref, robots, ref, robots}, refs)
	// Nothing waits any more.
	require.NoError(t, s.Sweep(t.Context()))
	require.Equal(t, ref, w.acts(s, annaActs))
	require.Equal(t, 5, d.count())
	require.Len(t, w.openings(s, ref), 2)
}

// A copy that starts knows nothing of who waits. Its sweep finds the newest openings without a name.
func TestNames_AfterAStart(t *testing.T) {
	w := newWorld(t)
	d, copyOf := w.named()
	d.away = true
	ref := w.acts(copyOf(), annaActs)
	d.away = false
	s := copyOf()
	require.NoError(t, s.Sweep(t.Context()))
	require.Equal(t, []Person{annaActs, anna}, w.openings(s, ref))
	require.NoError(t, s.Sweep(t.Context()))
	require.Equal(t, 2, d.count())
}

func TestNames_TwoCopiesFillInAtOnce(t *testing.T) {
	w := newWorld(t)
	d, copyOf := w.named()
	one, two := copyOf(), copyOf()
	d.away = true
	ref := w.acts(one, annaActs)
	require.Equal(t, ref, w.acts(two, annaActs))
	d.away = false
	// While the first copy asks, the second one does all of it.
	d.during = func() { require.NoError(t, two.Sweep(context.Background())) }
	require.NoError(t, one.Sweep(t.Context()))
	require.NoError(t, one.Sweep(t.Context()))
	require.NoError(t, two.Sweep(t.Context()))

	refs, commits := commitsOf(w.chain.of(ledger.KindPerson))
	for _, is := range refs {
		require.Equal(t, ref, is, "one reference")
	}
	distinct := map[string]bool{}
	for _, commit := range commits {
		distinct[commit] = true
		_, err := one.Open(t.Context(), ref, commit)
		require.NoError(t, err, "an opening for each commitment")
	}
	require.GreaterOrEqual(t, len(distinct), 2)
	all := w.openings(one, ref)
	require.Equal(t, annaActs, all[0])
	require.Equal(t, anna, all[len(all)-1])
	// No opening is left that no commitment names, once the sweep of a day later has looked.
	w.clock.Add(sweepAfter + time.Minute)
	require.NoError(t, one.Sweep(t.Context()))
	there, err := one.list(t.Context(), ref)
	require.NoError(t, err)
	require.Len(t, there, len(distinct))
}

func TestNames_ErasedMeanwhile(t *testing.T) {
	w := newWorld(t)
	d, copyOf := w.named()
	s := copyOf()
	d.away = true
	ref := w.acts(s, annaActs)
	require.Equal(t, 1, d.count())
	w.tombstone(ref)
	d.away = false
	require.NoError(t, s.Sweep(t.Context()))
	require.NoError(t, s.Sweep(t.Context()))
	require.Equal(t, 1, d.count(), "Heimdall is not asked for somebody who was erased")
	there, err := s.list(t.Context(), ref)
	require.NoError(t, err)
	require.Empty(t, there)
	refs, _ := commitsOf(w.chain.of(ledger.KindPerson))
	require.Equal(t, []string{ref}, refs)

	// The erasure comes while the name is asked for: the new opening is removed again, and no commitment is written.
	later := w.acts(s, annaActs)
	require.NotEqual(t, ref, later)
	require.Equal(t, 2, d.count())
	require.Equal(t, []Person{anna}, w.openings(s, later))
	robots := func() string {
		d.away = true
		defer func() { d.away = false }()
		return w.acts(s, robotActs)
	}()
	d.during = func() { w.tombstone(robots) }
	require.NoError(t, s.Sweep(t.Context()))
	require.NoError(t, s.Sweep(t.Context()))
	there, err = s.list(t.Context(), robots)
	require.NoError(t, err)
	require.Empty(t, there)
	refs, _ = commitsOf(w.chain.of(ledger.KindPerson))
	require.Equal(t, []string{ref, later, robots}, refs)
}

func TestNames_SomebodyWithoutAName(t *testing.T) {
	w := newWorld(t)
	d, copyOf := w.named()
	s := copyOf()
	delete(d.names, anna.who())
	ref := w.acts(s, annaActs)
	require.Equal(t, []Person{annaActs}, w.openings(s, ref))
	require.Equal(t, 1, d.count())
	// Not in the next minutes, whatever happens.
	for range 3 {
		require.Equal(t, ref, w.acts(s, annaActs))
		require.NoError(t, s.Sweep(t.Context()))
		w.clock.Add(time.Minute)
	}
	require.Equal(t, 1, d.count())
	require.Len(t, w.openings(s, ref), 1)
	// A day later once more, and then the name is there.
	w.clock.Add(askAgain)
	d.names[anna.who()] = anna.Name
	require.NoError(t, s.Sweep(t.Context()))
	require.Equal(t, 2, d.count())
	require.Equal(t, []Person{annaActs, anna}, w.openings(s, ref))

	// A name that cannot stand in an opening is none, and so is an empty one.
	for _, name := range []string{"", strings.Repeat("a", maxName+1), "half \xff"} {
		d.names[robot.who()] = name
		other := copyOf()
		before := d.count()
		robots := w.acts(other, robotActs)
		require.NoError(t, other.Sweep(t.Context()))
		require.Equal(t, before+1, d.count(), name)
		all := w.openings(other, robots)
		require.Equal(t, robotActs, all[len(all)-1])
	}
}

// Without anybody to ask, and for a caller that brings a name, nothing changes.
func TestNames_NobodyToAsk(t *testing.T) {
	w := newWorld(t)
	s := w.copy()
	ref := w.acts(s, annaActs)
	require.NoError(t, s.Sweep(t.Context()))
	require.Equal(t, []Person{annaActs}, w.openings(s, ref))
	require.Empty(t, s.unnamed)

	d, copyOf := w.named()
	named := copyOf()
	robots := w.acts(named, robot)
	require.Equal(t, []Person{robot}, w.openings(named, robots))
	require.Zero(t, d.count())
	// A caller that brings another name than the opening has gets a new opening, as before.
	other := robot
	other.Name = "Daily robot"
	require.Equal(t, robots, w.acts(named, other))
	require.Equal(t, []Person{robot, other}, w.openings(named, robots))
	require.Zero(t, d.count())
}
