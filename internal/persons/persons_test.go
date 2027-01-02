package persons

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha512"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/sealer"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

var (
	start = time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	anna  = Person{ID: "usr_01kdhs8c4e2v7m9qxw3tzr5b6n", Kind: KindPerson, Name: "Anna Smith"}
	robot = Person{ID: "key_01kdhs8c4e2v7m9qxw3tzr5b6p", Kind: KindKey, Name: "Nightly robot"}
)

type stored struct {
	data []byte
	at   time.Time
}

type memory struct {
	mu      sync.Mutex
	clock   *testkit.FakeClock
	objects map[string]stored
	// before is called without the lock, before a write. down says that no request is answered.
	before func(key string)
	down   bool
	// answer, when set, is what a write that was done answers.
	answer error
	// listed are the prefixes that were asked for.
	listed []string
}

func (m *memory) Get(_ context.Context, key string) (io.ReadCloser, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.down {
		return nil, errs.New("store_unavailable")
	}
	o, ok := m.objects[key]
	if !ok {
		return nil, errs.New("not_found")
	}
	return io.NopCloser(bytes.NewReader(o.data)), nil
}

func (m *memory) List(_ context.Context, prefix, after string) ([]blob.Object, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.listed = append(m.listed, prefix)
	if m.down {
		return nil, errs.New("store_unavailable")
	}
	var out []blob.Object
	for _, key := range slices.Sorted(maps.Keys(m.objects)) {
		if strings.HasPrefix(key, prefix) && key > after && len(out) < 2 {
			out = append(out, blob.Object{Key: key, Modified: m.objects[key].at})
		}
	}
	return out, nil
}

func (m *memory) PutIfAbsent(_ context.Context, key string, r io.Reader, _ int64) (bool, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return false, err
	}
	if m.before != nil {
		m.before(key)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.down {
		return false, errs.New("store_unavailable")
	}
	if _, ok := m.objects[key]; ok {
		return false, nil
	}
	m.objects[key] = stored{data, m.clock.Now()}
	return m.answer == nil, m.answer
}

func (m *memory) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.down {
		return errs.New("store_unavailable")
	}
	delete(m.objects, key)
	return nil
}

func (m *memory) names() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Sorted(maps.Keys(m.objects))
}

// safe is a key service that keeps what it sealed.
type safe struct {
	mu     sync.Mutex
	values map[string][]byte
	places []string
	down   bool
}

func (s *safe) Seal(_ context.Context, key string, plain []byte, aad string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.down {
		return "", errs.New("key_service_unavailable")
	}
	name := fmt.Sprintf("sealed:%d", len(s.places))
	s.places = append(s.places, key+" "+aad)
	s.values[name+" "+key+" "+aad] = slices.Clone(plain)
	return name, nil
}

func (s *safe) Open(_ context.Context, key, sealed, aad string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.down {
		return nil, errs.New("key_service_unavailable")
	}
	b, ok := s.values[sealed+" "+key+" "+aad]
	if !ok {
		return nil, sealer.ErrOpen
	}
	return slices.Clone(b), nil
}

// tables do what store.Persons does.
type tables struct {
	// removed says when the openings of an erased reference were gone.
	removed     map[string]time.Time
	mu          sync.Mutex
	applied     int64
	commitments []domain.Commitment
	erased      map[string]int64
	lookups     map[string]string
	others      map[string]string // the references that are not current, with their lookup
	key         string
	// during is called once without the lock, before something is applied.
	during func()
	// looked is called at each look for the erased ones, and applies counts what was applied.
	looked  func()
	applies int
	// race is called without the lock before each apply, as another copy that may be first. tying is called once without
	// the lock, before a lookup is written again.
	race  func()
	tying func()
}

func (r *tables) copy() *tables {
	return &tables{applied: r.applied, commitments: slices.Clone(r.commitments), erased: maps.Clone(r.erased), lookups: maps.Clone(r.lookups), others: maps.Clone(r.others), key: r.key}
}

func (r *tables) putBack(o *tables) {
	r.applied, r.commitments, r.erased, r.lookups, r.others, r.key = o.applied, o.commitments, o.erased, o.lookups, o.others, o.key
}

func (r *tables) Applied(context.Context) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.applied, nil
}

func (r *tables) add(commitments []domain.Commitment) {
	for _, c := range commitments {
		r.commitments = slices.DeleteFunc(r.commitments, func(o domain.Commitment) bool { return o.Ref == c.Ref && o.Commit == c.Commit })
		r.commitments = append(r.commitments, c)
	}
	slices.SortStableFunc(r.commitments, func(a, b domain.Commitment) int {
		return cmp.Or(cmp.Compare(a.Block, b.Block), cmp.Compare(a.Place, b.Place))
	})
}

func (r *tables) Apply(_ context.Context, from, n int64, commitments []domain.Commitment, erased []domain.Erased) (bool, error) {
	if during := r.during; during != nil {
		r.during = nil
		during()
	}
	if r.race != nil {
		r.race()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.applied != from {
		return false, nil
	}
	r.add(commitments)
	for _, e := range erased {
		r.erased[e.Ref] = e.Block
		r.untie(e.Ref)
	}
	r.applied = n
	r.applies++
	return true, nil
}

func (r *tables) Add(_ context.Context, commitments []domain.Commitment) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.add(commitments)
	return nil
}

func (r *tables) Commitments(context.Context) ([]domain.Commitment, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.commitments), nil
}

func (r *tables) Of(_ context.Context, ref string) ([]domain.Commitment, int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(r.commitments), func(c domain.Commitment) bool { return c.Ref != ref }), r.erased[ref], nil
}

func (r *tables) Erased(context.Context) (map[string]int64, error) {
	if looked := r.looked; looked != nil {
		looked()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return maps.Clone(r.erased), nil
}

func (r *tables) Remaining(context.Context) (map[string]int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := maps.Clone(r.erased)
	maps.DeleteFunc(out, func(ref string, _ int64) bool { return !r.removed[ref].IsZero() })
	return out, nil
}

func (r *tables) Removed(_ context.Context, ref string, at time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.removed == nil {
		r.removed = map[string]time.Time{}
	}
	r.removed[ref] = at
	return nil
}

func (r *tables) Tied(context.Context) (map[string]int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := map[string]int64{}
	for _, ref := range slices.Concat(slices.Collect(maps.Values(r.lookups)), slices.Collect(maps.Keys(r.others))) {
		if n, ok := r.erased[ref]; ok {
			out[ref] = n
		}
	}
	return out, nil
}

func (r *tables) NotErased(_ context.Context, ref string, block int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.erased[ref] == block {
		delete(r.erased, ref)
	}
	return nil
}

func (r *tables) Tie(_ context.Context, lookup, ref string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if is, ok := r.lookups[lookup]; ok {
		return is, nil
	}
	r.lookups[lookup] = ref
	return ref, nil
}

func (r *tables) Untie(_ context.Context, ref string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.untie(ref)
	return nil
}

func (r *tables) untie(ref string) {
	maps.DeleteFunc(r.lookups, func(_, is string) bool { return is == ref })
	delete(r.others, ref)
}

func (r *tables) TieAgain(_ context.Context, lookup, ref string) error {
	if tying := r.tying; tying != nil {
		r.tying = nil
		tying()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, erased := r.erased[ref]; erased {
		return nil
	}
	if _, ok := r.lookups[lookup]; ok {
		r.others[ref] = lookup
	} else {
		r.lookups[lookup] = ref
	}
	return nil
}

func (r *tables) Untied(context.Context) (out []string, _ error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, c := range r.commitments {
		_, erased := r.erased[c.Ref]
		_, other := r.others[c.Ref]
		if !erased && !other && !slices.Contains(out, c.Ref) && !slices.Contains(slices.Collect(maps.Values(r.lookups)), c.Ref) {
			out = append(out, c.Ref)
		}
	}
	return out, nil
}

func (r *tables) Same(_ context.Context, ref string) (out []string, _ error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	lookup := r.others[ref]
	for l, is := range r.lookups {
		if is == ref {
			lookup = l
		}
	}
	if is, ok := r.lookups[lookup]; ok {
		out = append(out, is)
	}
	for is, l := range r.others {
		if l == lookup {
			out = append(out, is)
		}
	}
	slices.Sort(out)
	return out, nil
}

func (r *tables) Refs(_ context.Context, lookup string) (out []string, _ error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if ref, ok := r.lookups[lookup]; ok {
		out = append(out, ref)
	}
	for ref, is := range r.others {
		if is == lookup {
			out = append(out, ref)
		}
	}
	slices.Sort(out)
	return out, nil
}

func (r *tables) Key(context.Context) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.key, nil
}

func (r *tables) AddKey(_ context.Context, sealed string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.key == "" {
		r.key = sealed
	}
	return nil
}

// chain is a ledger with one block for each call.
type chain struct {
	mu     sync.Mutex
	blocks [][]ledger.Entry
	fault  error
	// unread, when set, is a block that does not open.
	unread int64
}

func (c *chain) Append(ctx context.Context, values ...record.Value) (*ledger.Receipt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fault != nil {
		return nil, c.fault
	}
	var entries []ledger.Entry
	for _, v := range values {
		e, err := ledger.NewEntry(v)
		if err != nil {
			return nil, err
		}
		entries = append(entries, e)
	}
	c.blocks = append(c.blocks, entries)
	return &ledger.Receipt{}, nil
}

func (c *chain) Blocks(_ context.Context, n int64, each func(b *ledger.Block) error) error {
	c.mu.Lock()
	blocks := slices.Clone(c.blocks)
	c.mu.Unlock()
	for i := n; i < int64(len(blocks)); i++ {
		if i+1 == c.unread {
			return ledger.ErrBehind
		}
		if err := each(&ledger.Block{Header: ledger.Header{N: i + 1}, Entries: blocks[i]}); err != nil {
			return err
		}
	}
	return nil
}

func (c *chain) Block(_ context.Context, n int64) (*ledger.Block, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if n == c.unread {
		return nil, ledger.ErrBehind
	}
	if n < 1 || n > int64(len(c.blocks)) {
		return nil, errs.New("not_found")
	}
	return &ledger.Block{Header: ledger.Header{N: n}, Entries: c.blocks[n-1]}, nil
}

func (c *chain) of(kind string) (out []record.Value) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, b := range c.blocks {
		for _, e := range b {
			if e.Kind == kind {
				out = append(out, e.Value)
			}
		}
	}
	return out
}

func (c *chain) text() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out strings.Builder
	for _, b := range c.blocks {
		for _, e := range b {
			out.Write(append(e.Line, '\n'))
		}
	}
	return out.String()
}

type alerts struct {
	mu    sync.Mutex
	on    map[string][]string
	raw   []string
	clear map[string]int
}

func (a *alerts) Raise(_ context.Context, key string, data map[string]any) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.on[key], _ = data["refs"].([]string)
	text, err := json.Marshal(data)
	a.raw = append(a.raw, key+string(text))
	return err
}

func (a *alerts) Clear(_ context.Context, key string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.on, key)
	a.clear[key]++
	return nil
}

type world struct {
	t       *testing.T
	clock   *testkit.FakeClock
	objects *memory
	safe    *safe
	rows    *tables
	chain   *chain
	alerts  *alerts
}

func newWorld(t *testing.T) *world {
	c := testkit.Clock(start)
	return &world{t: t, clock: c, objects: &memory{clock: c, objects: map[string]stored{}}, safe: &safe{values: map[string][]byte{}},
		rows: &tables{erased: map[string]int64{}, lookups: map[string]string{}, others: map[string]string{}}, chain: &chain{},
		alerts: &alerts{on: map[string][]string{}, clear: map[string]int{}}}
}

func (w *world) copy() *Persons {
	return New(Options{Objects: w.objects, Sealer: w.safe, Rows: w.rows, Chain: w.chain, Ledger: w.chain, Alerts: w.alerts, Clock: w.clock,
		Tenant: "tnt_one"})
}

func field(name, text string) record.Member { return record.Field(name, record.TextValue(text)) }

// act is an entry that names a reference.
func acted(refs []string) []record.Value {
	return []record.Value{record.ObjectValue(field("kind", "act"), field("ref", refs[0]))}
}

func act(refs []string) ([]record.Value, error) { return acted(refs), nil }

func (w *world) acts(s *Persons, p Person) string {
	w.t.Helper()
	var ref string
	_, err := s.Append(w.t.Context(), []Person{p}, func(refs []string) ([]record.Value, error) { ref = refs[0]; return act(refs) })
	require.NoError(w.t, err)
	return ref
}

func (w *world) tombstone(ref string) {
	w.t.Helper()
	_, err := w.chain.Append(w.t.Context(), record.ObjectValue(field("kind", kindTombstone), field("ref", ref)))
	require.NoError(w.t, err)
}

func commitsOf(entries []record.Value) (refs, commits []string) {
	for _, e := range entries {
		ref, _ := e.Get("ref").Text()
		commit, _ := e.Get("commit").Text()
		refs, commits = append(refs, ref), append(commits, commit)
	}
	return refs, commits
}

func TestAppend_TheFirstActCommitsAndTheSecondDoesNot(t *testing.T) {
	w := newWorld(t)
	s := w.copy()
	ref := w.acts(s, anna)
	require.True(t, ids.Valid(ref, "vp"))
	require.Len(t, w.chain.blocks, 1)
	require.Len(t, w.chain.blocks[0], 2)
	require.Equal(t, ledger.KindPerson, w.chain.blocks[0][0].Kind, "the commitment stands before the act")
	require.True(t, w.chain.blocks[0][0].Known())
	require.Equal(t, ref, w.acts(s, anna))
	require.Equal(t, ref, w.acts(w.copy(), anna))
	refs, commits := commitsOf(w.chain.of(ledger.KindPerson))
	require.Equal(t, []string{ref}, refs)

	p, err := s.Open(t.Context(), ref, commits[0])
	require.NoError(t, err)
	require.Equal(t, anna, p)
	require.NotEqual(t, ref, w.acts(s, robot))
}

func TestAppend_TwoPeopleAndOneTwice(t *testing.T) {
	w := newWorld(t)
	_, err := w.copy().Append(t.Context(), []Person{anna, robot, anna}, func(refs []string) ([]record.Value, error) {
		require.Len(t, refs, 3)
		require.Equal(t, refs[0], refs[2])
		require.NotEqual(t, refs[0], refs[1])
		return act(refs)
	})
	require.NoError(t, err)
	require.Len(t, w.chain.of(ledger.KindPerson), 2)
}

func TestOpening_TheCommitmentCanBeRebuiltWithSHA384(t *testing.T) {
	w := newWorld(t)
	ref := w.acts(w.copy(), anna)
	_, commits := commitsOf(w.chain.of(ledger.KindPerson))
	name := w.objects.names()[0]
	require.Equal(t, "who/"+ref+"/000001-"+commits[0][len("sha384:"):][:16]+".who", name)
	place := "vor_person/tnt_one/vor/" + name
	require.Contains(t, w.safe.places, "odin-vor-persons "+place)
	require.Contains(t, w.safe.places, "odin-vor-persons vor_person_key/tnt_one/sealed_key")
	clearForm := w.safe.values[string(w.objects.objects[name].data)+" odin-vor-persons "+place]
	require.Regexp(t, `^\{"id":"`+anna.ID+`","kind":"person","name":"Anna Smith","salt":"[A-Za-z0-9+/]{43}="\}$`, string(clearForm))
	sum := sha512.Sum384(append([]byte{0}, clearForm...))
	require.Equal(t, commits[0], "sha384:"+hex.EncodeToString(sum[:]))
}

func TestAppend_AChangedNameIsANewCommitment(t *testing.T) {
	w := newWorld(t)
	s := w.copy()
	ref := w.acts(s, anna)
	married := anna
	married.Name = "Anna Jones"
	require.Equal(t, ref, w.acts(s, married))
	require.Equal(t, ref, w.acts(s, married))
	refs, commits := commitsOf(w.chain.of(ledger.KindPerson))
	require.Equal(t, []string{ref, ref}, refs)
	for i, want := range []Person{anna, married} {
		got, err := s.Open(t.Context(), ref, commits[i])
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	require.Equal(t, ref, w.acts(s, anna), "the first name again")
	require.Len(t, w.chain.of(ledger.KindPerson), 3)
	require.NoError(t, s.Sweep(t.Context()))
	require.Empty(t, w.alerts.on)
	require.Len(t, w.objects.names(), 3)
}

// Two copies take the same number at the same moment. Each opening has a name of its own, and both stand.
func TestAppend_TwoFirstActsAtOnce(t *testing.T) {
	w := newWorld(t)
	first, second := w.copy(), w.copy()
	var other string
	once := false
	w.objects.before = func(string) {
		if !once {
			once = true
			other = w.acts(second, anna)
		}
	}
	mine := w.acts(first, anna)
	require.Equal(t, mine, other)
	names := w.objects.names()
	require.Len(t, names, 2)
	require.Contains(t, names[0], "/000001-")
	require.Contains(t, names[1], "/000001-")
	refs, commits := commitsOf(w.chain.of(ledger.KindPerson))
	require.Equal(t, []string{mine, mine}, refs)
	for _, commit := range commits {
		p, err := first.Open(t.Context(), mine, commit)
		require.NoError(t, err)
		require.Equal(t, anna, p)
	}
	require.NoError(t, first.Sweep(t.Context()))
	require.Empty(t, w.alerts.on)
	require.Equal(t, mine, w.acts(first, anna))
	require.Len(t, w.chain.of(ledger.KindPerson), 2)
}

func TestAppend_ManyAtOnceGiveOneReference(t *testing.T) {
	w := newWorld(t)
	refs := make([]string, 8)
	var all sync.WaitGroup
	for i := range refs {
		s := w.copy()
		all.Go(func() {
			_, err := s.Append(context.Background(), []Person{anna}, func(r []string) ([]record.Value, error) { refs[i] = r[0]; return act(r) })
			if err != nil {
				refs[i] = err.Error()
			}
		})
	}
	all.Wait()
	require.Len(t, slices.Compact(refs), 1, refs)
	require.True(t, ids.Valid(refs[0], "vp"), refs[0])
	require.NoError(t, w.copy().Sweep(t.Context()))
	require.Empty(t, w.alerts.on)
}

// The opening is in the store before its commitment is in the ledger. When the act fails it is used again, and a day later
// it is removed.
func TestSweep_RemovesAnOpeningWithoutACommitment(t *testing.T) {
	w := newWorld(t)
	s := w.copy()
	fails := func(p Person) {
		w.chain.fault = errors.New("no block")
		_, err := s.Append(t.Context(), []Person{p}, act)
		require.Error(t, err)
		w.chain.fault = nil
	}
	fails(anna)
	left := w.objects.names()
	require.Len(t, left, 1)
	require.Empty(t, w.chain.blocks)
	require.NoError(t, s.Sweep(t.Context()))
	require.Equal(t, left, w.objects.names(), "an act may still be on its way")

	w.clock.Add(freshFor - time.Nanosecond)
	ref := w.acts(s, anna)
	require.Equal(t, left, w.objects.names(), "a fresh one is used")
	require.Len(t, w.chain.of(ledger.KindPerson), 1)

	married := anna
	married.Name = "Anna Jones"
	fails(married)
	w.clock.Add(freshFor)
	require.Equal(t, ref, w.acts(s, married))
	require.Len(t, w.objects.names(), 3, "one that is not fresh is not used")
	require.Contains(t, w.objects.names()[2], "/000003-")
	w.clock.Add(sweepAfter - freshFor)
	require.NoError(t, s.Sweep(t.Context()))
	require.Len(t, w.objects.names(), 3)
	w.clock.Add(time.Nanosecond)
	require.NoError(t, s.Sweep(t.Context()))
	require.Len(t, w.objects.names(), 2)
	w.clock.Add(1000 * time.Hour)
	require.NoError(t, s.Sweep(t.Context()))
	require.Len(t, w.objects.names(), 2, "what the ledger commits to stays")
	require.Empty(t, w.alerts.on)
}

func TestErase_NothingJoinsThePersonToTheOldReference(t *testing.T) {
	w := newWorld(t)
	s := w.copy()
	ref := w.acts(s, anna)
	other := w.acts(s, robot)
	_, commits := commitsOf(w.chain.of(ledger.KindPerson))
	require.ErrorIs(t, s.Erase(t.Context(), ref), ErrNoTombstone)
	require.Len(t, w.objects.names(), 2)

	database := w.rows.copy()
	objects := maps.Clone(w.objects.objects)
	w.tombstone(ref)
	require.NoError(t, s.Erase(t.Context(), ref))
	gone := func() {
		t.Helper()
		require.NotContains(t, strings.Join(w.objects.names(), " "), ref)
		require.NotContains(t, slices.Collect(maps.Values(w.rows.lookups)), ref)
		_, err := s.Open(t.Context(), ref, commits[0])
		require.ErrorIs(t, err, ErrNotOpened)
	}
	gone()
	require.Len(t, w.objects.names(), 1)
	require.Equal(t, w.clock.Now(), w.rows.removed[ref])

	// Older copies of the store and of the database are put back.
	w.rows.putBack(database.copy())
	w.objects.objects = maps.Clone(objects)
	w.clock.Add(time.Hour)
	require.NoError(t, w.copy().Sweep(t.Context()))
	gone()
	require.Equal(t, w.clock.Now(), w.rows.removed[ref], "they are gone since now")
	w.clock.Add(time.Hour)
	require.NoError(t, w.copy().Sweep(t.Context()))
	require.Equal(t, w.clock.Now().Add(-time.Hour), w.rows.removed[ref], "nothing was there any more")
	require.Empty(t, w.alerts.on)

	// The person acts before any sweep.
	w.rows.putBack(database.copy())
	w.objects.objects = maps.Clone(objects)
	again := w.acts(s, anna)
	require.NotEqual(t, ref, again)
	require.NotContains(t, slices.Collect(maps.Values(w.rows.lookups)), ref)
	require.NoError(t, s.Sweep(t.Context()))
	gone()
	require.Equal(t, again, w.acts(s, anna))
	require.Equal(t, other, w.acts(s, robot))
}

// A tombstone comes while the opening is being written. The writer finds it and leaves nothing behind.
func TestAppend_ThePersonIsErasedMeanwhile(t *testing.T) {
	w := newWorld(t)
	s := w.copy()
	ref := w.acts(s, anna)
	eraser := w.copy()
	once := false
	w.objects.before = func(string) {
		if !once {
			once = true
			w.tombstone(ref)
			require.NoError(t, eraser.Erase(t.Context(), ref))
		}
	}
	married := anna
	married.Name = "Anna Jones"
	again := w.acts(s, married)
	require.NotEqual(t, ref, again)
	names := w.objects.names()
	require.Len(t, names, 1)
	require.Contains(t, names[0], again)
}

// A copy that ended between its write and its look leaves an opening of an erased person. The next sweep removes it.
func TestSweep_RemovesWhatASlowCopyWroteAfterTheErasure(t *testing.T) {
	w := newWorld(t)
	s := w.copy()
	ref := w.acts(s, anna)
	w.tombstone(ref)
	require.NoError(t, s.Erase(t.Context(), ref))
	_, _, err := s.write(t.Context(), ref, 2, anna)
	require.NoError(t, err)
	require.Len(t, w.objects.names(), 1)
	require.NoError(t, s.Sweep(t.Context()))
	require.Empty(t, w.objects.names())
}

func TestSweep_AMissingOpening(t *testing.T) {
	w := newWorld(t)
	s := w.copy()
	ref := w.acts(s, anna)
	kept := maps.Clone(w.objects.objects)
	require.NoError(t, s.Sweep(t.Context()))
	require.Equal(t, 1, w.alerts.clear[MissingAlert])
	require.NoError(t, w.objects.Delete(t.Context(), w.objects.names()[0]))
	require.NoError(t, s.Sweep(t.Context()))
	require.Equal(t, map[string][]string{MissingAlert: {ref}}, w.alerts.on)

	require.Equal(t, ref, w.acts(s, anna), "only a tombstone ends a reference")
	require.Len(t, w.chain.of(ledger.KindPerson), 2, "there is a new opening")
	require.NoError(t, s.Sweep(t.Context()))
	require.Equal(t, map[string][]string{MissingAlert: {ref}}, w.alerts.on)

	maps.Copy(w.objects.objects, kept)
	require.NoError(t, s.Sweep(t.Context()))
	require.Empty(t, w.alerts.on)
	w.tombstone(ref)
	require.NoError(t, s.Erase(t.Context(), ref))
	require.Empty(t, w.objects.names(), "the erasure finds the old opening too")
}

// Another copy commits to another name with a lower number, and later. What counts is the ledger, not the number.
func TestAppend_TheNewestCommitmentOfTheLedgerCounts(t *testing.T) {
	w := newWorld(t)
	first, second := w.copy(), w.copy()
	ref := w.acts(first, anna)
	married := anna
	married.Name = "Anna Jones"
	_, jones, err := first.write(t.Context(), ref, 2, married)
	require.NoError(t, err)
	_, smith, err := first.write(t.Context(), ref, 3, anna)
	require.NoError(t, err)
	// In one block, so that the place decides too.
	commit := func(c string) record.Value {
		return record.ObjectValue(field("kind", ledger.KindPerson), field("ref", ref), field("commit", c))
	}
	_, err = w.chain.Append(t.Context(), commit(smith), commit(jones))
	require.NoError(t, err)
	require.Equal(t, ref, w.acts(second, married))
	require.Len(t, w.chain.of(ledger.KindPerson), 3, "the newest one is hers")
	require.Equal(t, ref, w.acts(second, anna))
	entries := w.chain.of(ledger.KindPerson)
	require.Len(t, entries, 4, "the newest one is not hers")
	_, commits := commitsOf(entries[3:])
	p, err := first.Open(t.Context(), ref, commits[0])
	require.NoError(t, err)
	require.Equal(t, anna, p)
}

func TestApply_AnOlderDatabaseIsPutBackMeanwhile(t *testing.T) {
	w := newWorld(t)
	s := w.copy()
	ref := w.acts(s, anna)
	empty := newWorld(t).rows
	empty.key = w.rows.key
	other := w.acts(s, robot)
	w.tombstone(ref)
	w.acts(s, robot)
	w.rows.during = func() { w.rows.putBack(empty) }
	require.NoError(t, s.Sweep(t.Context()))
	require.Len(t, w.rows.commitments, 2)
	require.Contains(t, w.rows.erased, ref)
	require.EqualValues(t, len(w.chain.blocks), w.rows.applied)
	w.clock.Add(sweepAfter + time.Hour)
	require.NoError(t, s.Sweep(t.Context()))
	require.Len(t, w.objects.names(), 1)
	require.Contains(t, w.objects.names()[0], other)
}

func TestApply_ManyBlocksAndAFault(t *testing.T) {
	w := newWorld(t)
	s := w.copy()
	ref := w.acts(s, anna)
	for range applyBlocks * 2 {
		_, err := w.chain.Append(t.Context(), acted([]string{ref})...)
		require.NoError(t, err)
	}
	w.tombstone(ref)
	require.NoError(t, s.apply(t.Context()))
	require.Equal(t, 3, w.rows.applies)

	other := w.acts(s, robot)
	w.tombstone(other)
	w.acts(s, robot)
	w.tombstone("vp_01kdhs8c4e2v7m9qxw3tzr5b6n")
	w.rows.putBack(newWorld(t).rows)
	w.chain.unread = int64(len(w.chain.blocks))
	require.ErrorIs(t, s.Sweep(t.Context()), ledger.ErrBehind)
	require.Equal(t, w.chain.unread-1, w.rows.applied, "what comes before the fault counts")
	require.NotContains(t, strings.Join(w.objects.names(), " "), ref)
	require.NotContains(t, strings.Join(w.objects.names(), " "), other)
}

// While the ledger does not open, no opening is taken for one that nobody commits to.
func TestSweep_RemovesNothingUnusedWhileTheLedgerDoesNotOpen(t *testing.T) {
	w := newWorld(t)
	s := w.copy()
	w.acts(s, anna)
	w.acts(s, robot)
	w.clock.Add(sweepAfter + time.Hour)
	w.rows.putBack(newWorld(t).rows)
	w.chain.unread = 2
	require.ErrorIs(t, s.Sweep(t.Context()), ledger.ErrBehind)
	require.Len(t, w.objects.names(), 2)
	require.Empty(t, w.alerts.on)
	require.Zero(t, w.alerts.clear[MissingAlert], "nothing is said to be whole")
}

// A database from before the first act is put back. The person keeps the reference, so that an erasure finds the name.
func TestAppend_TheDatabaseIsFromBeforeTheFirstAct(t *testing.T) {
	for _, keyToo := range []bool{false, true} {
		w := newWorld(t)
		s := w.copy()
		before := w.rows.copy()
		if !keyToo {
			w.acts(s, robot)
			before.key = w.rows.key
		}
		ref := w.acts(s, anna)
		w.rows.putBack(before)
		w.safe.down = true
		_, err := s.Append(t.Context(), []Person{anna}, act)
		require.ErrorIs(t, err, ErrUnavailable, "nobody gets a reference while an opening cannot be read")
		w.safe.down = false
		require.Equal(t, ref, w.acts(s, anna))
		refs, err := s.References(t.Context(), ref)
		require.NoError(t, err)
		require.Equal(t, []string{ref}, refs)
	}
}

// The older opening is away while the person acts, and then there again.
func TestReferences_APersonWithTwo(t *testing.T) {
	w := newWorld(t)
	s := w.copy()
	before := w.rows.copy()
	first := w.acts(s, anna)
	kept := w.objects.objects
	w.objects.objects = map[string]stored{}
	w.rows.putBack(before)
	second := w.acts(s, anna)
	require.NotEqual(t, first, second)
	maps.Copy(w.objects.objects, kept)
	require.NoError(t, s.Sweep(t.Context()))
	require.Equal(t, second, w.acts(s, anna))
	want := []string{first, second}
	slices.Sort(want)
	for _, ref := range want {
		refs, err := s.References(t.Context(), ref)
		require.NoError(t, err)
		require.Equal(t, want, refs)
	}
	w.tombstone(first)
	w.tombstone(second)
	require.NoError(t, s.Sweep(t.Context()))
	require.Empty(t, w.objects.names())
	require.Empty(t, w.rows.lookups)
	require.Empty(t, w.rows.others)
	require.NotContains(t, want, w.acts(s, anna))
}

// A row is not enough to destroy anything: the ledger is asked.
func TestSweep_TheTablesAreWrong(t *testing.T) {
	w := newWorld(t)
	s := w.copy()
	ref := w.acts(s, anna)
	require.NoError(t, s.Sweep(t.Context()))

	w.rows.erased[ref] = 1
	require.Equal(t, ref, w.acts(w.copy(), anna))
	w.rows.erased[ref] = 1
	require.NoError(t, w.copy().Sweep(t.Context()))
	require.Empty(t, w.rows.erased)
	require.Len(t, w.objects.names(), 1)
	require.Len(t, w.rows.lookups, 1)

	for range scanBlocks {
		_, err := w.chain.Append(t.Context(), acted([]string{ref})...)
		require.NoError(t, err)
	}
	last := w.acts(s, robot)
	require.NoError(t, s.apply(t.Context()))
	w.rows.commitments = nil
	w.clock.Add(sweepAfter + time.Hour)
	require.NoError(t, s.Sweep(t.Context()))
	require.Len(t, w.rows.commitments, 1)
	require.NoError(t, s.Sweep(t.Context()))
	require.Len(t, w.rows.commitments, 2)
	require.Equal(t, last, w.rows.commitments[1].Ref)
	require.NoError(t, s.Sweep(t.Context()))
	require.Len(t, w.objects.names(), 2)
	require.Empty(t, w.alerts.on)
}

// A person is erased between the look at the openings and the alert.
func TestSweep_AnErasureIsNoMissingOpening(t *testing.T) {
	w := newWorld(t)
	s := w.copy()
	ref := w.acts(s, anna)
	require.NoError(t, s.Sweep(t.Context()))
	require.NoError(t, w.objects.Delete(t.Context(), w.objects.names()[0]))
	looks := 0
	w.rows.looked = func() {
		if looks++; looks == 2 {
			w.rows.mu.Lock()
			w.rows.erased[ref] = 2
			w.rows.mu.Unlock()
		}
	}
	require.NoError(t, s.Sweep(t.Context()))
	require.Equal(t, 2, looks)
	require.Empty(t, w.alerts.on)
}

func TestOpening_ThatWasChangedOrMoved(t *testing.T) {
	w := newWorld(t)
	s := w.copy()
	ref := w.acts(s, anna)
	other := w.acts(s, robot)
	refs, commits := commitsOf(w.chain.of(ledger.KindPerson))
	require.Equal(t, []string{ref, other}, refs)
	name := func(ref string) string {
		return w.objects.names()[slices.IndexFunc(w.objects.names(), func(n string) bool { return strings.Contains(n, ref) })]
	}
	mine, its := name(ref), name(other)
	good := w.objects.objects[mine]

	w.objects.objects[mine] = w.objects.objects[its]
	_, err := s.Open(t.Context(), ref, commits[0])
	require.ErrorIs(t, err, ErrDiffers, "it opens under its own name only")
	require.Equal(t, map[string][]string{DifferAlert: {ref}}, w.alerts.on)
	require.NoError(t, s.Sweep(t.Context()))
	require.Equal(t, map[string][]string{DifferAlert: {ref}}, w.alerts.on)
	w.objects.objects[mine] = good
	require.NoError(t, s.Sweep(t.Context()))
	require.Empty(t, w.alerts.on)

	// Another name, sealed with the right key for the right place.
	forged, err := openingOf(Person{ID: anna.ID, Kind: KindPerson, Name: "Eve"}, make([]byte, saltSize))
	require.NoError(t, err)
	sealed, err := w.safe.Seal(t.Context(), sealKey, forged, s.place(mine))
	require.NoError(t, err)
	w.objects.objects[mine] = stored{[]byte(sealed), start}
	o, ok := objectOf(blob.Object{Key: mine})
	require.True(t, ok)
	_, _, err = s.open(t.Context(), o)
	require.ErrorIs(t, err, ErrDiffers, "its name says another commitment")
	require.NoError(t, w.copy().Sweep(t.Context()), "a sweep finds it by itself")
	require.Equal(t, map[string][]string{DifferAlert: {ref}}, w.alerts.on)

	require.Equal(t, ref, w.acts(s, anna), "acting goes on")
	require.Len(t, w.chain.of(ledger.KindPerson), 3)
}

func TestSweep_GoesRound(t *testing.T) {
	w := newWorld(t)
	s := w.copy()
	for i := range lookAt + 5 {
		w.acts(s, Person{ID: fmt.Sprintf("usr_%d", i), Kind: KindPerson, Name: "a"})
	}
	last := slices.Max(slices.Collect(maps.Values(w.rows.lookups)))
	for name := range w.objects.objects {
		if strings.Contains(name, last) {
			w.objects.objects[name] = stored{[]byte("nothing"), start}
		}
	}
	sweeper := w.copy()
	require.NoError(t, sweeper.Sweep(t.Context()))
	require.Empty(t, w.alerts.on)
	require.Zero(t, w.alerts.clear[DifferAlert], "nothing is said to be whole before all was read")
	require.NoError(t, sweeper.Sweep(t.Context()))
	require.Equal(t, map[string][]string{DifferAlert: {last}}, w.alerts.on)
}

func TestStores_AreAway(t *testing.T) {
	w := newWorld(t)
	s := w.copy()
	ref := w.acts(s, anna)
	_, commits := commitsOf(w.chain.of(ledger.KindPerson))
	for _, down := range []*bool{&w.objects.down, &w.safe.down} {
		*down = true
		_, err := s.Open(t.Context(), ref, commits[0])
		require.ErrorIs(t, err, ErrUnavailable)
		_, err = s.Append(t.Context(), []Person{robot}, act)
		require.ErrorIs(t, err, ErrUnavailable)
		require.ErrorIs(t, s.Sweep(t.Context()), ErrUnavailable)
		*down = false
	}
	require.Empty(t, w.alerts.on)
	require.Len(t, w.chain.blocks, 1)

	w.objects.answer = errors.New("the connection broke")
	w.acts(s, robot)
	require.Len(t, w.objects.names(), 2)
}

func TestAppend_RefusesWhatIsNoPerson(t *testing.T) {
	w := newWorld(t)
	for name, p := range map[string]Person{
		"no id": {"", KindPerson, "a"}, "kind": {"usr_1", "robot", "a"}, "long name": {"usr_1", KindPerson, strings.Repeat("a", maxName+1)},
		"long id": {strings.Repeat("a", maxID+1), KindPerson, "a"}, "no text": {"usr_1", KindPerson, "\xff"},
	} {
		_, err := w.copy().Append(t.Context(), []Person{p}, act)
		require.ErrorIs(t, err, ErrRefused, name)
	}
	require.Empty(t, w.objects.names())
	require.Empty(t, w.chain.blocks)
}

func TestNothing_HoldsAnIDANameOrASalt(t *testing.T) {
	var log bytes.Buffer
	logx.Setup(&log, "test", true)
	t.Cleanup(func() { logx.Setup(os.Stdout, "", false) })
	w := newWorld(t)
	s := w.copy()
	var said []string
	fails := func(err error) {
		t.Helper()
		require.Error(t, err)
		said = append(said, err.Error())
	}
	ref := w.acts(s, anna)
	second := w.acts(s, robot)
	_, commits := commitsOf(w.chain.of(ledger.KindPerson))
	_, err := s.Append(t.Context(), []Person{{anna.ID, "x", anna.Name}}, act)
	fails(err)
	_, err = s.Append(t.Context(), []Person{{anna.ID, KindPerson, anna.Name + "\xff"}}, act)
	fails(err)
	w.objects.down = true
	_, err = s.Append(t.Context(), []Person{anna}, act)
	fails(err)
	w.objects.down = false
	for name := range w.objects.objects {
		if strings.Contains(name, second) {
			w.objects.objects[name] = stored{[]byte("nothing"), start}
		} else {
			delete(w.objects.objects, name)
		}
	}
	require.NoError(t, s.Sweep(t.Context()))
	_, err = s.Open(t.Context(), ref, commits[0])
	fails(err)
	_, err = s.Open(t.Context(), second, commits[1])
	fails(err)
	require.Len(t, w.alerts.on, 2)
	w.tombstone(second)
	require.NoError(t, s.Sweep(t.Context()))

	rows, err := json.Marshal(map[string]any{"a": w.rows.commitments, "b": w.rows.erased, "c": w.rows.lookups, "d": w.rows.key})
	require.NoError(t, err)
	all := strings.Join(append(said, w.alerts.raw...), "\n") + log.String() + w.chain.text() + string(rows) + strings.Join(w.objects.names(), "\n")
	require.Contains(t, all, "persons.erased_again")
	secrets := []string{anna.ID, anna.Name, robot.ID, robot.Name}
	for _, clearForm := range w.safe.values {
		v, err := record.Parse(clearForm, maxObject)
		if err != nil {
			secrets = append(secrets, string(clearForm), hex.EncodeToString(clearForm), base64.StdEncoding.EncodeToString(clearForm))
			continue
		}
		text, _ := v.Get("salt").Text()
		salt, err := base64.StdEncoding.DecodeString(text)
		require.NoError(t, err)
		require.Len(t, salt, saltSize)
		secrets = append(secrets, text, hex.EncodeToString(salt), base64.RawURLEncoding.EncodeToString(salt), fmt.Sprint(salt))
	}
	require.Greater(t, len(secrets), 8)
	for i, secret := range secrets {
		require.False(t, strings.Contains(all, secret), "secret %d is somewhere", i)
	}
}

// A reference that nothing opens is looked at once by an act. After that only the sweep looks.
func TestTieAgain_AnActLooksOnceAtWhatNothingOpens(t *testing.T) {
	w := newWorld(t)
	s := w.copy()
	var refs []string
	for i := range 100 {
		refs = append(refs, w.acts(s, Person{ID: fmt.Sprintf("usr_%03d", i), Kind: KindPerson, Name: "n"}))
	}
	// An older database is back and the openings are gone.
	w.rows.mu.Lock()
	for _, ref := range refs {
		w.rows.untie(ref)
	}
	w.rows.mu.Unlock()
	w.objects.mu.Lock()
	clear(w.objects.objects)
	w.objects.mu.Unlock()
	folders := func() (n int) {
		w.objects.mu.Lock()
		defer w.objects.mu.Unlock()
		for _, prefix := range w.objects.listed {
			if slices.ContainsFunc(refs, func(ref string) bool { return strings.Contains(prefix, ref) }) {
				n++
			}
		}
		w.objects.listed = nil
		return n
	}
	folders()
	own := w.acts(s, anna)
	require.Equal(t, 100, folders(), "the first act looks at each")
	require.Equal(t, own, w.acts(s, anna))
	_, err := s.Find(t.Context(), robot)
	require.NoError(t, err)
	_, err = s.References(t.Context(), own)
	require.NoError(t, err)
	require.Zero(t, folders(), "a second act lists none of their folders")
	require.NoError(t, s.Sweep(t.Context()))
	require.GreaterOrEqual(t, folders(), 100, "the sweep looks at each")
	w.acts(s, anna)
	require.Zero(t, folders())
}

// An opening that is there and can be read is used: the sweep ties its reference again, and an act after it looks no more.
func TestTieAgain_AnOpeningThatCameBack(t *testing.T) {
	w := newWorld(t)
	s := w.copy()
	ref := w.acts(s, anna)
	w.rows.mu.Lock()
	w.rows.untie(ref)
	w.rows.mu.Unlock()
	w.objects.mu.Lock()
	kept := maps.Clone(w.objects.objects)
	clear(w.objects.objects)
	w.objects.mu.Unlock()
	_, err := s.Find(t.Context(), robot)
	require.NoError(t, err)
	w.objects.mu.Lock()
	maps.Copy(w.objects.objects, kept)
	w.objects.mu.Unlock()
	require.NoError(t, s.Sweep(t.Context()))
	require.Equal(t, ref, w.acts(s, anna), "no second reference")
	// It loses its lookup once more: it counts as new, and the act looks at it.
	w.rows.mu.Lock()
	w.rows.untie(ref)
	w.rows.mu.Unlock()
	require.Equal(t, ref, w.acts(s, anna))
}

// The erasure of a reference ends between the read of its opening and the write of its lookup: no row comes back.
func TestTieAgain_ErasedMeanwhile(t *testing.T) {
	w := newWorld(t)
	s := w.copy()
	ref := w.acts(s, anna)
	w.rows.mu.Lock()
	w.rows.untie(ref)
	w.rows.mu.Unlock()
	w.rows.tying = func() {
		w.rows.mu.Lock()
		defer w.rows.mu.Unlock()
		w.rows.erased[ref] = 1
	}
	_, err := s.Find(t.Context(), robot)
	require.NoError(t, err)
	require.Nil(t, w.rows.tying, "the lookup was about to be written")
	require.NotContains(t, w.rows.lookups, ref)
	require.NotContains(t, slices.Collect(maps.Values(w.rows.lookups)), ref)
	require.NotContains(t, w.rows.others, ref)
}

// Another copy is first ten times, and each time the tables stand further: that is no failure. Tables that stand still are.
func TestApply_LostRacesThatMoveForward(t *testing.T) {
	w := newWorld(t)
	s := w.copy()
	for i := range 14 {
		w.acts(s, Person{ID: fmt.Sprintf("usr_%03d", i), Kind: KindPerson, Name: "n"})
	}
	all := w.rows.copy()
	empty := newWorld(t).rows
	empty.key = w.rows.key
	w.rows.putBack(empty)
	lost := 0
	w.rows.race = func() {
		if lost == 10 {
			return
		}
		lost++
		w.rows.mu.Lock()
		defer w.rows.mu.Unlock()
		// The other copy applied one block more.
		w.rows.applied++
		w.rows.add(slices.DeleteFunc(slices.Clone(all.commitments), func(c domain.Commitment) bool { return c.Block != w.rows.applied }))
	}
	_, err := s.Find(t.Context(), robot)
	require.NoError(t, err)
	require.Equal(t, 10, lost)
	require.EqualValues(t, len(w.chain.blocks), w.rows.applied)
	require.Len(t, w.rows.commitments, 14, "one for each person that acted")

	// The tables go to and fro between two places: after five tries that found nothing new the act gives up.
	w.rows.putBack(empty)
	lost = 0
	w.rows.race = func() {
		lost++
		w.rows.mu.Lock()
		defer w.rows.mu.Unlock()
		w.rows.applied = 1 - w.rows.applied
	}
	_, err = s.Find(t.Context(), robot)
	require.ErrorIs(t, err, ErrUnavailable)
	require.Equal(t, tries+2, lost, "the start and block 1 were new once each, and then five tries found nothing new")
}
