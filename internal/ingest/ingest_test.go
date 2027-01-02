package ingest

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/sealer"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/vor/internal/apitest"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/note"
	"github.com/iRavenIO/vor/internal/persons"
	"github.com/iRavenIO/vor/internal/segment"
)

const origin = "https://odin.test"

var (
	start   = time.Now() // an id has the time of the machine
	errDown = errors.New("it is down")
	anna    = caller{owner: persons.Person{ID: "usr_anna", Kind: persons.KindPerson}, hash: "a"}
	ben     = caller{owner: persons.Person{ID: "usr_ben", Kind: persons.KindPerson}, hash: "b"}
)

func signers(t testing.TB, seed byte) []record.Signer {
	t.Helper()
	a, err := record.NewSigner(record.AlgMLDSA87, bytes.Repeat([]byte{seed}, 32))
	require.NoError(t, err)
	b, err := record.NewSigner(record.AlgECDSAP384, bytes.Repeat([]byte{seed}, 48))
	require.NoError(t, err)
	return []record.Signer{a, b}
}

// memory is an object store.
type memory struct {
	mu      sync.Mutex
	objects map[string][]byte
	// taken is when each object was written, by the clock now. Without a clock a listing tells no time.
	taken map[string]time.Time
	now   func() time.Time
	// keep is the beginning of the names that a removal leaves, as a removal does whose answer came and whose work was lost.
	keep string
}

func (m *memory) Get(_ context.Context, key string) (io.ReadCloser, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.objects[key]
	if !ok {
		return nil, errs.New("not_found")
	}
	return io.NopCloser(bytes.NewReader(slices.Clone(b))), nil
}

func (m *memory) List(_ context.Context, prefix, after string) (out []blob.Object, _ error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, key := range slices.Sorted(maps.Keys(m.objects)) {
		if strings.HasPrefix(key, prefix) && key > after {
			out = append(out, blob.Object{Key: key, Size: int64(len(m.objects[key])), Modified: m.taken[key]})
		}
	}
	return out, nil
}

func (m *memory) PutIfAbsent(_ context.Context, key string, r io.Reader, _ int64) (bool, error) {
	b, err := io.ReadAll(r)
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.objects[key]; ok || err != nil {
		return false, err
	}
	m.objects[key] = b
	if m.now != nil {
		if m.taken == nil {
			m.taken = map[string]time.Time{}
		}
		m.taken[key] = m.now()
	}
	return true, nil
}

func (m *memory) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.keep == "" || !strings.HasPrefix(key, m.keep) {
		delete(m.objects, key)
	}
	return nil
}

func (m *memory) names(prefix string) []string {
	all, _ := m.List(context.Background(), prefix, "")
	var out []string
	for _, o := range all {
		out = append(out, o.Key)
	}
	return out
}

// tables are the database: the mark, the rows of the senders and the labels.
type tables struct {
	mu      sync.Mutex
	mark    *domain.Mark
	applied int64
	rows    map[string]domain.Sender
	labels  map[string]string
	heard   map[string]int64
	down    bool
	writes  int
}

type moment struct {
	mark    *domain.Mark
	applied int64
	rows    map[string]domain.Sender
}

func (d *tables) copy() moment {
	d.mu.Lock()
	defer d.mu.Unlock()
	return moment{d.mark, d.applied, maps.Clone(d.rows)}
}

func (d *tables) putBack(m moment) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.mark, d.applied, d.rows = m.mark, m.applied, maps.Clone(m.rows)
}

func (d *tables) change(id string, f func(s *domain.Sender)) {
	d.mu.Lock()
	defer d.mu.Unlock()
	is := d.rows[id]
	is.Keys = slices.Clone(is.Keys)
	f(&is)
	d.rows[id] = is
}

func (d *tables) Mark(context.Context) (domain.Mark, bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.mark == nil {
		return domain.Mark{}, false, nil
	}
	return *d.mark, true, nil
}

func (d *tables) SetMark(_ context.Context, m domain.Mark) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.mark == nil || m.N > d.mark.N {
		d.mark = &m
	}
	return nil
}

func (d *tables) All(context.Context) ([]domain.Sender, int64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.down {
		return nil, 0, errDown
	}
	return state{senders: d.rows}.sorted(nil), d.applied, nil
}

func (d *tables) write(from, n int64, list []domain.Sender, anew bool) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.down {
		return false, errDown
	}
	if n < from {
		return false, errors.New("less than the tables know")
	}
	if d.mark == nil || d.applied != from {
		return false, nil
	}
	if anew {
		d.rows = map[string]domain.Sender{}
	}
	for _, s := range list {
		d.rows[s.ID] = s
	}
	d.applied = n
	d.writes++
	return true, nil
}

func (d *tables) Apply(_ context.Context, from, n int64, list []domain.Sender) (bool, error) {
	return d.write(from, n, list, false)
}

func (d *tables) Replace(_ context.Context, from, n int64, list []domain.Sender) (bool, error) {
	return d.write(from, n, list, true)
}

func (d *tables) Label(_ context.Context, id, label string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.labels[id]; !ok {
		d.labels[id] = label
	}
	return nil
}

func (d *tables) Unlabel(_ context.Context, ids ...string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, id := range ids {
		delete(d.labels, id)
	}
	return nil
}

func (d *tables) Heard(context.Context) (map[string]int64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return maps.Clone(d.heard), nil
}

func (d *tables) Hear(_ context.Context, at int64, ids ...string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, id := range ids {
		d.heard[id] = max(d.heard[id], at)
	}
	return nil
}

// told keeps the alerts and the events.
type told struct {
	mu     sync.Mutex
	on     map[string]map[string]any
	raised map[string]int
	stuck  int                 // how many ends of an alert do not get through
	events map[string][]string // the subjects, by id
	order  []string
	down   bool
}

func (a *told) Raise(_ context.Context, key string, data map[string]any) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.on[key] = data
	a.raised[key]++
	return nil
}

func (a *told) Clear(_ context.Context, key string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, on := a.on[key]; on && a.stuck > 0 {
		a.stuck--
		return errDown
	}
	delete(a.on, key)
	return nil
}

func (a *told) PublishAs(_ context.Context, subject, id string, actor queue.Actor, _ any) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.down {
		return errDown
	}
	if actor != (queue.Actor{}) {
		return errors.New("an event names who acted")
	}
	if len(a.events[id]) == 0 {
		a.order = append(a.order, strings.TrimPrefix(subject, "odin.vor.sender."))
	}
	a.events[id] = append(a.events[id], subject)
	return nil
}

func (a *told) isOn(key string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, on := a.on[key]
	return on
}

// people gives a reference for each person, as package persons does.
type people struct {
	l    *ledger.Ledger
	refs *sync.Map
	// lost makes the answer of the next append get lost after the block was written.
	lost func() bool
	// erased are the references whose openings were destroyed.
	erased []string
}

func (p *people) ref(who persons.Person) string {
	id, _ := p.refs.LoadOrStore(who.ID, "vp_"+strings.ToLower(hashOf(who.ID)[:26]))
	return "vp_0" + strings.NewReplacer("i", "a", "l", "b", "o", "c", "u", "d").Replace(id.(string)[3:28])
}

func (p *people) Append(ctx context.Context, who []persons.Person, of entries) (*ledger.Receipt, error) {
	var refs []string
	for _, w := range who {
		refs = append(refs, p.ref(w))
	}
	act, err := of(refs)
	if err != nil {
		return nil, err
	}
	r, err := p.l.Append(ctx, act...)
	if err == nil && p.lost != nil && p.lost() {
		return nil, errDown
	}
	return r, err
}

func (p *people) Find(_ context.Context, who persons.Person) ([]string, error) {
	if _, ok := p.refs.Load(who.ID); !ok {
		return nil, nil
	}
	return []string{p.ref(who)}, nil
}

// References gives the one reference that a person has here, also when nobody knows it.
func (p *people) References(_ context.Context, ref string) ([]string, error) {
	return []string{ref}, nil
}

func (p *people) Erase(_ context.Context, ref string) error {
	p.erased = append(p.erased, ref)
	return nil
}

type noSeal struct{}

func (noSeal) Seal(_ context.Context, key string, plain []byte, aad string) (string, error) {
	return key + " " + aad + " " + base64.StdEncoding.EncodeToString(plain), nil
}

func (noSeal) Open(_ context.Context, key, sealed, aad string) ([]byte, error) {
	plain, ok := strings.CutPrefix(sealed, key+" "+aad+" ")
	if !ok {
		return nil, sealer.ErrOpen
	}
	return base64.StdEncoding.DecodeString(plain)
}

type world struct {
	t     *testing.T
	clock *testkit.FakeClock
	cache *testkit.FakeCache
	store *memory
	db    *tables
	told  *told
	refs  *sync.Map
	auto  bool
	// ended are the rows of the tombstones, and taken the exports.
	ended      *ended
	ruled      *ruledRows
	noteRows   *notedRows
	reviewRows *reviewedRows
	// reviewDays is the setting vor.review.every_days.
	reviewDays int64
	// keepNotes is how many days a note is kept.
	keepNotes int64
	taken     *taken
	// two says that a deletion needs two persons, and waits are those that wait for the second.
	two   bool
	waits *waits
	// askedFor are the rows of the erasures.
	askedFor *erasures
	// ring has the receipt keys.
	ring *apitest.Ring
}

func newWorld(t *testing.T) *world {
	c := testkit.Clock(start)
	return &world{t: t, clock: c, ring: apitest.NewRing(t, signers(t, 1), 21), cache: testkit.Cache(c), store: &memory{objects: map[string][]byte{}},
		db:   &tables{rows: map[string]domain.Sender{}, labels: map[string]string{}, heard: map[string]int64{}},
		told: &told{on: map[string]map[string]any{}, raised: map[string]int{}, events: map[string][]string{}}, refs: &sync.Map{},
		ended: &ended{}, ruled: &ruledRows{}, noteRows: &notedRows{}, reviewRows: &reviewedRows{}, taken: &taken{}, waits: &waits{}, askedFor: &erasures{}}
}

type copyOf struct {
	*Service
	people *people
	stop   func()
}

func (w *world) reader() ledger.Reader {
	return ledger.Reader{Objects: w.store, Keys: w.ring.Keys, Before: w.ring.Before}
}

// copy starts a copy of the service. Its tables are kept only when a test says so.
func (w *world) copy() *copyOf {
	w.t.Helper()
	reg := NewRegistry(RegistryOptions{Rows: w.db, Chain: w.reader(), Events: w.told, Alerts: w.told, Clock: w.clock})
	segments := segment.New(segment.Options{Sealed: w.store, Working: w.store, Sealer: noSeal{}, Clock: w.clock, Tenant: "tnt_one"})
	deletions := &Deleter{Rows: w.ended, Chain: w.reader(), Keys: segments, Exports: w.taken, Files: w.store, Events: w.told, Clock: w.clock,
		KeepDays: func() int64 { return 35 }}
	rules := NewRules(RulesOptions{Rows: w.ruled, Chain: w.reader(), Alerts: w.told, Events: w.told, Clock: w.clock, Moved: reg.Moved})
	notes := &NoteKeeper{Rows: w.noteRows, Chain: w.reader(), Files: w.store, Clock: w.clock, Ready: rules.Ready,
		KeepDays: func() int64 { return w.keepNotes }, CopyDays: func() int64 { return 35 }}
	reviews := &ReviewKeeper{Rows: w.reviewRows, Chain: w.reader(), Alerts: w.told, Clock: w.clock, EveryDays: func() int64 { return w.reviewDays }}
	seen := func(ctx context.Context, b *ledger.Block) error {
		if err := reg.Seen(ctx, b); err != nil {
			return err
		}
		rules.Seen(b)
		notes.Seen(b)
		reviews.Seen(b)
		deletions.Seen(b)
		return nil
	}
	l := ledger.New(ledger.Options{Reader: w.reader(), Marks: w.db, Alerts: w.told, Queue: testkit.Queue("tnt_one", w.clock), Clock: w.clock,
		Pairs: w.ring, Tenant: "tnt_one", Origin: origin, Gather: func() time.Duration { return 0 },
		Newer: []string{kindRetention, kindHold, kindRelease},
		Judge: func(calls [][]ledger.Entry) []error {
			out := reg.Judge(calls)
			for _, judge := range []func([][]ledger.Entry) []error{rules.Judge, notes.Judge} {
				for i, err := range judge(calls) {
					if out[i] == nil {
						out[i] = err
					}
				}
			}
			return out
		}, Seen: seen, Senders: reg.Senders})
	ctx, cancel := context.WithCancel(context.Background())
	var running sync.WaitGroup
	running.Go(func() { l.Run(ctx) })
	running.Go(func() { reg.ReadBack(ctx) })
	stop := sync.OnceFunc(func() { cancel(); running.Wait() })
	w.t.Cleanup(stop)
	p := &people{l: l, refs: w.refs}
	w.store.now = w.clock.Now
	mib := func(n int64) func() int64 { return func() int64 { return n << 20 } }
	out := &copyOf{people: p, stop: stop, Service: &Service{Registry: reg, Ledger: l, People: p, Labels: w.db,
		Segments: segments, Deletions: deletions, Rules: rules, Kept: notes, Reviews: reviews,
		Chain: l, Alerts: w.told, MaxBatch: mib(8), MaxWaiting: mib(256), MaxWaitingSender: mib(1024),
		Notes: &note.Notes{Objects: w.store, Sealer: noSeal{}, Clock: w.clock, Tenant: "tnt_one"}, Cache: w.cache, Clock: w.clock, Origin: origin,
		Asking:      &Asking{Rows: w.waits, Sealer: noSeal{}, Tenant: "tnt_one", Two: func() bool { return w.two }},
		Hints:       &Hints{Cache: w.cache, Sealer: noSeal{}, Clock: w.clock, Tenant: "tnt_one"},
		DelayDays:   func() int64 { return 7 },
		Erasures:    w.askedFor,
		AutoApprove: func() bool { return w.auto }}}
	deletions.Range, notes.Ledger = out.Range, l
	out.Silence = &Silence{Rows: w.db, Registry: reg, Clock: w.clock, Days: func() int64 { return 14 }}
	return out
}

func device(n byte) string {
	return "0192f0c4-0000-7000-8000-0000000000" + string([]byte{'0' + n/10, '0' + n%10})
}

// statement signs a statement with the keys of the seed. change may alter its members first.
func statement(t testing.TB, seed byte, device, nonce string, change func(m map[string]record.Value)) []byte {
	t.Helper()
	sign := signers(t, seed)
	var keys []record.Value
	for _, s := range sign {
		k := s.Public()
		keys = append(keys, record.ObjectValue(text("alg", k.Algorithm()), text("key_id", k.ID()),
			text("public_key", base64.StdEncoding.EncodeToString(k.Raw()))))
	}
	m := map[string]record.Value{"audience": record.TextValue(origin), "device_id": record.TextValue(device), "keys": record.ArrayValue(keys...),
		"nonce": record.TextValue(nonce), "previous": record.ArrayValue(), "schema": record.TextValue("aviary-key-change/v1"),
		"ts": record.WholeValue(start.UnixMicro())}
	if change != nil {
		change(m)
	}
	var members []record.Member
	for name, v := range m {
		members = append(members, record.Field(name, v))
	}
	signed, err := record.Sign(record.PrefixKeyChange, record.ObjectValue(members...), sign...)
	require.NoError(t, err)
	return signed
}

func (w *world) nonce(c *copyOf, by caller) string {
	w.t.Helper()
	nonce, ends, err := c.Challenge(w.t.Context(), by)
	require.NoError(w.t, err)
	require.Equal(w.t, 5*time.Minute, ends.Sub(w.clock.Now()))
	return nonce
}

func (w *world) enrol(c *copyOf, by caller, n byte) domain.Sender {
	w.t.Helper()
	is, err := c.Enrol(w.t.Context(), by, "a label", "device", statement(w.t, n+10, device(n), w.nonce(c, by), nil))
	require.NoError(w.t, err)
	return is
}

// said gives the acts of the ledger in order, and checks that each header names the digest that its entries give.
func (w *world) said() (out []string) {
	w.t.Helper()
	r, err := beginning()
	require.NoError(w.t, err)
	require.NoError(w.t, w.reader().Blocks(w.t.Context(), 0, func(b *ledger.Block) error {
		if err := r.take(w.t.Context(), b); err != nil {
			return err
		}
		require.True(w.t, r.agrees, "block %d", b.N)
		for _, e := range b.Entries {
			if e.Kind == ledger.KindSender {
				act, _ := e.Value.Get("act").Text()
				out = append(out, act)
				require.True(w.t, e.Known())
				for _, private := range []string{"usr_", "a label", "She left"} {
					require.NotContains(w.t, string(e.Line), private)
				}
			}
		}
		return nil
	}))
	return out
}

func refused(t *testing.T, err error, code string) {
	t.Helper()
	require.True(t, errs.Is(fault(t.Context(), err), code), "%v is not %s", err, code)
}

func TestSender_FromEnrolmentToRetirement(t *testing.T) {
	w := newWorld(t)
	c := w.copy()
	is := w.enrol(c, anna, 1)
	require.Equal(t, "pending", is.State)
	require.Equal(t, "device", is.Sort)
	require.Empty(t, is.Class)
	require.Len(t, is.KeyIDs(), 2)
	require.Equal(t, "a label", w.db.labels[is.ID])

	own, err := c.Own(t.Context(), anna, device(1))
	require.NoError(t, err)
	require.Equal(t, is, own)
	_, err = c.Own(t.Context(), ben, device(1))
	refused(t, err, "sender_not_found")
	_, err = c.Own(t.Context(), anna, device(2))
	refused(t, err, "sender_not_found")

	is, err = c.Approve(t.Context(), ben, is.ID, "", "")
	require.NoError(t, err)
	require.Equal(t, "active", is.State)
	require.Equal(t, "default", is.Class)
	_, err = c.Approve(t.Context(), ben, is.ID, "default", "")
	require.NoError(t, err, "a second time changes nothing")
	_, err = c.Approve(t.Context(), ben, is.ID, "other", "")
	refused(t, err, "version_conflict")
	_, err = c.Approve(t.Context(), ben, "snd_00000000000000000000000000", "", "")
	refused(t, err, "sender_not_found")

	for range 2 {
		is, err = c.Retire(t.Context(), ben, is.ID, "She left the company.")
		require.NoError(t, err)
		require.Equal(t, "retired", is.State)
	}
	require.Len(t, w.store.names("note/"), 1)
	_, err = c.Approve(t.Context(), ben, is.ID, "", "")
	refused(t, err, "sender_retired")
	require.Equal(t, []string{"enrolled", "approved", "retired"}, w.said())

	require.NoError(t, c.Registry.Keep(t.Context()))
	require.NoError(t, c.Registry.Check(t.Context()))
	require.Equal(t, []string{"enrolled", "approved", "retired"}, w.told.order)
	require.Equal(t, is, w.db.rows[is.ID])
	require.False(t, w.told.isOn(DifferAlert))
}

func TestApprove_LinksAnOlderSenderOnly(t *testing.T) {
	w := newWorld(t)
	c := w.copy()
	first, second, third := w.enrol(c, anna, 1), w.enrol(c, anna, 2), w.enrol(c, anna, 3)
	for _, previous := range []string{second.ID, third.ID, "snd_00000000000000000000000000"} {
		_, err := c.Approve(t.Context(), ben, second.ID, "", previous)
		refused(t, err, "invalid_request")
	}
	is, err := c.Approve(t.Context(), ben, second.ID, "", first.ID)
	require.NoError(t, err)
	require.Equal(t, first.ID, is.Previous)
	_, err = c.Approve(t.Context(), ben, third.ID, "", "")
	require.NoError(t, err)
	is, err = c.Approve(t.Context(), ben, third.ID, "", second.ID)
	require.NoError(t, err, "also after the approval")
	require.Equal(t, second.ID, is.Previous)
	_, err = c.Approve(t.Context(), ben, third.ID, "", first.ID)
	refused(t, err, "version_conflict")
	require.Equal(t, []string{"enrolled", "enrolled", "enrolled", "approved", "linked", "approved", "linked"}, w.said())
}

func TestEnrol_ApprovesAtOnceWhenTheSettingSaysSo(t *testing.T) {
	w := newWorld(t)
	w.auto = true
	require.Equal(t, "active", w.enrol(w.copy(), anna, 1).State)
	require.Equal(t, []string{"enrolled", "approved"}, w.said())
}

func TestEnrol_RefusesAStatement(t *testing.T) {
	w := newWorld(t)
	c := w.copy()
	other := signers(t, 99)
	replaced := func(name string, v record.Value) func(map[string]record.Value) {
		return func(m map[string]record.Value) { m[name] = v }
	}
	for name, change := range map[string]func(m map[string]record.Value){
		"another installation": replaced("audience", record.TextValue("https://other.test")),
		"more members":         replaced("name", record.TextValue("Anna Smith")),
		"a device with a name": replaced("device_id", record.TextValue("annas-laptop")),
		"older keys":           replaced("previous", record.ArrayValue(record.TextValue(other[0].Public().ID()))),
		"no time":              func(m map[string]record.Value) { delete(m, "ts") },
		"one key":              func(m map[string]record.Value) { m["keys"] = record.ArrayValue(m["keys"].Items()[0]) },
		"a key twice": func(m map[string]record.Value) {
			m["keys"] = record.ArrayValue(m["keys"].Items()[0], m["keys"].Items()[0])
		},
		"a key id of another": func(m map[string]record.Value) {
			k := m["keys"].Items()[0]
			m["keys"] = record.ArrayValue(record.ObjectValue(text("alg", other[0].Public().Algorithm()), text("key_id", other[0].Public().ID()),
				record.Field("public_key", k.Get("public_key"))), m["keys"].Items()[1])
		},
		"keys that did not sign": func(m map[string]record.Value) {
			var keys []record.Value
			for _, s := range other {
				keys = append(keys, record.ObjectValue(text("alg", s.Public().Algorithm()), text("key_id", s.Public().ID()),
					text("public_key", base64.StdEncoding.EncodeToString(s.Public().Raw()))))
			}
			m["keys"] = record.ArrayValue(keys...)
		},
		"a nonce of nobody": replaced("nonce", record.TextValue(base64.StdEncoding.EncodeToString(make([]byte, 32)))),
		"a short nonce":     replaced("nonce", record.TextValue("AAAA")),
	} {
		_, err := c.Enrol(t.Context(), anna, "l", "device", statement(t, 11, device(1), w.nonce(c, anna), change))
		require.Error(t, err, name)
		refused(t, err, "statement_refused")
	}

	good := statement(t, 11, device(1), w.nonce(c, anna), nil)
	// A third signature could carry any text as its key id.
	v, err := record.Parse(good, domain.MaxStatement)
	require.NoError(t, err)
	var members []record.Member
	for _, m := range v.Members() {
		if m.Name == "signatures" {
			m.Value = record.ArrayValue(append(slices.Clone(m.Value.Items()), record.ObjectValue(text("alg", "x"), text("key_id", "Anna Smith"), text("sig", "AAAA")))...)
		}
		members = append(members, m)
	}
	more, err := record.ObjectValue(members...).Canonical()
	require.NoError(t, err)
	seal, err := record.Sign(record.PrefixSeal, record.ObjectValue(text("schema", "aviary-seal/v1"), text("device_id", device(1))), signers(t, 11)...)
	require.NoError(t, err)
	for name, signed := range map[string][]byte{"a third signature": more, "a seal": seal, "nothing": nil, "a line feed": append(slices.Clone(good), '\n')} {
		_, err := c.Enrol(t.Context(), anna, "l", "device", signed)
		require.Error(t, err, name)
		refused(t, err, "statement_refused")
	}

	_, err = c.Enrol(t.Context(), ben, "l", "device", good)
	refused(t, err, "statement_refused")
	late := statement(t, 11, device(1), w.nonce(c, anna), nil)
	w.clock.Add(5*time.Minute + time.Second)
	_, err = c.Enrol(t.Context(), anna, "l", "device", late)
	refused(t, err, "statement_refused")

	nonce := w.nonce(c, anna)
	_, err = c.Enrol(t.Context(), anna, "l", "device", statement(t, 11, device(1), nonce, nil))
	require.NoError(t, err)
	_, err = c.Enrol(t.Context(), anna, "l", "device", statement(t, 12, device(2), nonce, nil))
	refused(t, err, "statement_refused")
	require.Equal(t, []string{"enrolled"}, w.said())
}

func TestEnrol_ADeviceOfAnotherOwnerOrWithOtherKeys(t *testing.T) {
	w := newWorld(t)
	c := w.copy()
	is := w.enrol(c, anna, 1)
	_, err := c.Enrol(t.Context(), ben, "l", "device", statement(t, 11, device(1), w.nonce(c, ben), nil))
	refused(t, err, "sender_exists")
	_, err = c.Enrol(t.Context(), anna, "l", "device", statement(t, 12, device(1), w.nonce(c, anna), nil))
	refused(t, err, "sender_exists")
	again, err := c.Enrol(t.Context(), anna, "another", "core", statement(t, 11, device(1), w.nonce(c, anna), nil))
	require.NoError(t, err)
	require.Equal(t, is, again)
	require.Equal(t, "a label", w.db.labels[is.ID])
	require.Equal(t, []string{"enrolled"}, w.said())
}

func TestEnrol_TheSameStatementManyTimesInTwoCopiesIsOneSender(t *testing.T) {
	w := newWorld(t)
	copies := []*copyOf{w.copy(), w.copy()}
	signed := statement(t, 11, device(1), w.nonce(copies[0], anna), nil)
	got, faults := make([]domain.Sender, 4), make([]error, 4)
	var all sync.WaitGroup
	for i := range got {
		all.Go(func() { got[i], faults[i] = copies[i%2].Enrol(t.Context(), anna, "l", "device", signed) })
	}
	all.Wait()
	for i := range got {
		require.NoError(t, faults[i])
		require.Equal(t, got[0], got[i])
	}
	require.Equal(t, []string{"enrolled"}, w.said())
}

func TestEnrol_AnAnswerThatWasLost(t *testing.T) {
	w := newWorld(t)
	c := w.copy()
	c.people.lost = func() bool { return true }
	signed := statement(t, 11, device(1), w.nonce(c, anna), nil)
	_, err := c.Enrol(t.Context(), anna, "l", "device", signed)
	refused(t, err, "store_unavailable")
	require.Empty(t, w.db.labels)
	is, err := c.Enrol(t.Context(), anna, "l", "device", signed)
	require.NoError(t, err)
	require.Equal(t, "l", w.db.labels[is.ID])
	_, err = c.Retire(t.Context(), anna, is.ID, "She left the company.")
	refused(t, err, "store_unavailable")
	require.Len(t, w.store.names("note/"), 1, "the entry names the note")
	_, err = c.Retire(t.Context(), anna, is.ID, "She left the company.")
	require.NoError(t, err)
	require.Len(t, w.store.names("note/"), 1)
	require.Equal(t, []string{"enrolled", "retired"}, w.said())
}

func TestEnrol_SixInAnHour(t *testing.T) {
	w := newWorld(t)
	c := w.copy()
	for n := range byte(6) {
		w.enrol(c, anna, n)
	}
	_, err := c.Enrol(t.Context(), anna, "l", "device", statement(t, 20, device(20), w.nonce(c, anna), nil))
	refused(t, err, "rate_limited")
	w.enrol(c, ben, 21)
	w.clock.Add(time.Hour + time.Second)
	w.enrol(c, anna, 22)
}

func TestRetire_OfTwoAtOnceOneCounts(t *testing.T) {
	w := newWorld(t)
	copies := []*copyOf{w.copy(), w.copy()}
	is := w.enrol(copies[0], anna, 1)
	faults := make([]error, 4)
	var all sync.WaitGroup
	for i := range faults {
		all.Go(func() { _, faults[i] = copies[i%2].Retire(t.Context(), ben, is.ID, "She left the company.") })
	}
	all.Wait()
	require.NoError(t, errors.Join(faults...))
	require.Equal(t, []string{"enrolled", "retired"}, w.said())
	require.Len(t, w.store.names("note/"), 1, "a note that no entry names is removed")
}

func TestRegistry_ACrashBetweenTheBlockAndTheTables(t *testing.T) {
	w := newWorld(t)
	c := w.copy()
	is := w.enrol(c, anna, 1)
	require.NoError(t, c.Registry.Keep(t.Context()))
	_, err := c.Retire(t.Context(), ben, is.ID, "She left the company.")
	require.NoError(t, err)
	c.stop()
	require.Equal(t, "pending", w.db.rows[is.ID].State)

	next := w.copy()
	got, err := next.Own(t.Context(), anna, device(1))
	require.NoError(t, err)
	require.Equal(t, "retired", got.State)
	require.NoError(t, next.Registry.Keep(t.Context()))
	require.Equal(t, "retired", w.db.rows[is.ID].State)
	require.Equal(t, []string{"enrolled", "retired"}, w.told.order)
}

func TestRegistry_EventsWaitForTheQueue(t *testing.T) {
	w := newWorld(t)
	c, other := w.copy(), w.copy()
	is := w.enrol(c, anna, 1)
	w.told.down = true
	require.Error(t, c.Registry.Keep(t.Context()))
	require.Empty(t, w.db.rows, "the tables do not say that it is done")
	w.told.down = false
	require.NoError(t, c.Registry.Keep(t.Context()))
	_, err := other.Own(t.Context(), anna, device(1))
	require.NoError(t, err)
	require.NoError(t, other.Registry.Keep(t.Context()))
	require.Len(t, w.told.events, 1, "each copy gives the event the same id")
	require.Contains(t, w.db.rows, is.ID)
}

func TestRegistry_ARowChangedByHand(t *testing.T) {
	key := signers(t, 77)[1].Public()
	for name, change := range map[string]func(s *domain.Sender){
		"state":    func(s *domain.Sender) { s.State = "active" },
		"owner":    func(s *domain.Sender) { s.Owner = "vp_00000000000000000000000000" },
		"previous": func(s *domain.Sender) { s.Previous = "snd_00000000000000000000000000" },
		"block":    func(s *domain.Sender) { s.Block++ },
		"key": func(s *domain.Sender) {
			s.Keys[0] = domain.SenderKey{Alg: key.Algorithm(), ID: key.ID(), Public: key.Raw(), From: s.Block}
		},
		"bytes of a key under its old id": func(s *domain.Sender) { s.Keys[0].Public = key.Raw() },
		"no keys":                         func(s *domain.Sender) { s.Keys = nil },
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			c := w.copy()
			is := w.enrol(c, anna, 1)
			_, err := c.Retire(t.Context(), ben, is.ID, "She left the company.")
			require.NoError(t, err)
			require.NoError(t, c.Registry.Keep(t.Context()))
			right := w.db.rows[is.ID]

			// While a copy runs.
			w.db.change(is.ID, change)
			require.NoError(t, c.Registry.Check(t.Context()))
			require.Positive(t, w.told.raised[DifferAlert])
			require.False(t, w.told.isOn(DifferAlert), "it ends when the tables are right")
			require.Equal(t, right, w.db.rows[is.ID])

			// While none runs.
			c.stop()
			w.db.change(is.ID, change)
			raised := w.told.raised[DifferAlert]
			next := w.copy()
			require.NoError(t, next.Ledger.Follow(t.Context()))
			_, err = next.Own(t.Context(), anna, device(1))
			refused(t, err, "store_unavailable")
			require.NoError(t, next.Registry.Keep(t.Context()))
			require.Greater(t, w.told.raised[DifferAlert], raised)
			got, err := next.Own(t.Context(), anna, device(1))
			require.NoError(t, err)
			require.Equal(t, right, got)
			require.Equal(t, right, w.db.rows[is.ID])
			require.NoError(t, next.Registry.Check(t.Context()))
			require.False(t, w.told.isOn(DifferAlert))
			require.Equal(t, []string{"enrolled", "retired"}, w.said())
			require.Len(t, w.told.events, 2)
		})
	}
}

func TestRegistry_ARowThatNoLedgerKnows(t *testing.T) {
	w := newWorld(t)
	c := w.copy()
	is := w.enrol(c, anna, 1)
	require.NoError(t, c.Registry.Keep(t.Context()))
	planted := w.db.rows[is.ID]
	planted.ID, planted.DeviceID = "snd_00000000000000000000000000", device(9)
	w.db.rows[planted.ID] = planted
	require.NoError(t, c.Registry.Check(t.Context()))
	require.Len(t, w.db.rows, 1)
	_, err := c.Own(t.Context(), anna, device(9))
	refused(t, err, "sender_not_found")
}

func TestRegistry_AnOlderDatabaseIsPutBack(t *testing.T) {
	for name, running := range map[string]bool{"while a copy runs": true, "while none runs": false} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			c := w.copy()
			is := w.enrol(c, anna, 1)
			require.NoError(t, c.Registry.Keep(t.Context()))
			older := w.db.copy()
			_, err := c.Retire(t.Context(), ben, is.ID, "She left the company.")
			require.NoError(t, err)
			w.enrol(c, anna, 2)
			require.NoError(t, c.Registry.Keep(t.Context()))
			newer := w.db.copy()
			if !running {
				c.stop()
			}
			w.db.putBack(older)
			if !running {
				c = w.copy()
			}
			got, err := c.Own(t.Context(), anna, device(1))
			require.NoError(t, err)
			require.Equal(t, "retired", got.State)
			require.NoError(t, c.Registry.Keep(t.Context()))
			require.NoError(t, c.Registry.Check(t.Context()))
			require.Equal(t, newer.rows, w.db.rows)
			require.False(t, w.told.isOn(DifferAlert))
			require.Len(t, w.told.events, 3)
			for id, sent := range w.told.events {
				require.Len(t, slices.Compact(sent), 1, id)
			}
		})
	}
}

func TestRegistry_AnOlderObjectStoreIsPutBack(t *testing.T) {
	w := newWorld(t)
	c := w.copy()
	w.enrol(c, anna, 1)
	is := w.enrol(c, anna, 2)
	require.NoError(t, c.Registry.Keep(t.Context()))
	c.stop()
	// Also the mark is older, so that only the tables of the senders know of the block.
	w.db.mark = nil
	require.NoError(t, w.store.Delete(t.Context(), ledger.Key(is.Block)))
	next := w.copy()
	_, err := next.Own(t.Context(), anna, device(2))
	refused(t, err, "ledger_behind")
	require.Len(t, w.db.rows, 2, "nothing is removed")
	require.NotContains(t, w.store.names("ledger/"), ledger.Key(is.Block), "and nothing is written")
}

func TestRegistry_ABlockThatOnlyTheTablesKnow(t *testing.T) {
	w := newWorld(t)
	c := w.copy()
	is := w.enrol(c, anna, 1)
	require.NoError(t, c.Registry.Keep(t.Context()))
	right := w.db.applied
	w.db.applied = 1_000_000
	w.db.change(is.ID, func(s *domain.Sender) { s.State = "active" })
	blocks := len(w.store.names("ledger/"))
	for range 2 {
		require.NoError(t, c.Registry.Keep(t.Context()))
		require.ErrorIs(t, c.Registry.Check(t.Context()), ledger.ErrBehind)
		require.True(t, w.told.isOn(DifferAlert))
		_, err := c.Own(t.Context(), anna, device(1))
		refused(t, err, "ledger_behind")
		_, err = c.people.l.Append(t.Context(), entry(actRetired, is.ID, is.DeviceID, record.ObjectValue(text("kind", "system")), text("said", record.HashOf(nil).String())))
		require.Error(t, err)
	}
	c.stop()
	next := w.copy()
	w.told.on = map[string]map[string]any{}
	_, err := next.Own(t.Context(), anna, device(1))
	refused(t, err, "ledger_behind")
	require.True(t, w.told.isOn(DifferAlert))
	require.Len(t, w.store.names("ledger/"), blocks, "nothing is written")

	// Once a person has put the number right, the changed row is put right from the ledger.
	w.db.applied = right
	_, err = next.Own(t.Context(), anna, device(1))
	refused(t, err, "store_unavailable")
	require.NoError(t, next.Registry.Keep(t.Context()))
	require.NoError(t, next.Registry.Check(t.Context()))
	got, err := next.Own(t.Context(), anna, device(1))
	require.NoError(t, err)
	require.Equal(t, "pending", got.State)
	require.False(t, w.told.isOn(DifferAlert))
}

func TestRegistry_TheAlertEndsInTheCopyThatRaisedIt(t *testing.T) {
	w := newWorld(t)
	c := w.copy()
	is := w.enrol(c, anna, 1)
	check := func() error {
		require.NoError(t, c.Registry.Keep(t.Context()))
		return c.Registry.Check(t.Context())
	}
	require.NoError(t, check())
	right := w.db.applied
	for range 2 {
		w.db.applied = 1_000_000
		require.ErrorIs(t, check(), ledger.ErrBehind)
		require.True(t, w.told.isOn(DifferAlert))
		w.db.applied = right
		require.NoError(t, check())
		require.False(t, w.told.isOn(DifferAlert))
		got, err := c.Own(t.Context(), anna, device(1))
		require.NoError(t, err)
		require.Equal(t, is, got)
	}
}

func TestRegistry_AnotherCopyHasReadMore(t *testing.T) {
	w := newWorld(t)
	c, other := w.copy(), w.copy()
	is := w.enrol(c, anna, 1)
	require.NoError(t, other.Ledger.Follow(t.Context()))
	_, err := c.Retire(t.Context(), ben, is.ID, "She left the company.")
	require.NoError(t, err)
	require.NoError(t, c.Registry.Keep(t.Context()))
	require.NoError(t, other.Registry.Keep(t.Context()))
	require.NoError(t, other.Registry.Check(t.Context()))
	require.NoError(t, other.Registry.Keep(t.Context()))
	require.Equal(t, "retired", w.db.rows[is.ID].State)
	require.False(t, w.told.isOn(DifferAlert))
	got, err := other.Own(t.Context(), anna, device(1))
	require.NoError(t, err)
	require.Equal(t, "retired", got.State)
}

func TestRegistry_AStoreThatIsAwayIsNoEmptyStore(t *testing.T) {
	w := newWorld(t)
	c := w.copy()
	w.enrol(c, anna, 1)
	require.NoError(t, c.Registry.Keep(t.Context()))
	c.stop()
	w.db.down = true
	next := w.copy()
	_, err := next.Own(t.Context(), anna, device(1))
	refused(t, err, "store_unavailable")
	require.Error(t, next.append(t.Context(), ben, func([]string) ([]record.Value, error) { return nil, nil }))
	w.db.down = false
	_, err = next.Own(t.Context(), anna, device(1))
	require.NoError(t, err)
}

func TestRegistry_AHeaderThatNamesOtherSenders(t *testing.T) {
	w := newWorld(t)
	c := w.copy()
	is := w.enrol(c, anna, 1)
	// A writer that does not know the senders names the digest of none.
	wrong := ledger.New(ledger.Options{Reader: w.reader(), Marks: w.db, Alerts: w.told, Queue: testkit.Queue("tnt_one", w.clock), Clock: w.clock,
		Pairs: apitest.NewRing(t, signers(t, 1), 21), Tenant: "tnt_one", Origin: origin, Gather: func() time.Duration { return 0 }})
	w.clock.Add(time.Hour)
	wrong.Look(t.Context())
	_, err := c.Own(t.Context(), anna, device(1))
	refused(t, err, "store_unavailable")
	_, err = c.Approve(t.Context(), ben, is.ID, "", "")
	refused(t, err, "store_unavailable")
	require.Error(t, c.Registry.Keep(t.Context()))
	require.True(t, w.told.isOn(DifferAlert))
	// The next block of a right writer names the right ones.
	w.clock.Add(time.Hour)
	right := w.copy()
	require.NoError(t, right.Ledger.Follow(t.Context()))
	require.NoError(t, c.Ledger.Follow(t.Context()))
	require.NoError(t, c.Registry.Keep(t.Context()))
	require.NoError(t, c.Registry.Check(t.Context()))
	require.False(t, w.told.isOn(DifferAlert))
	_, err = c.Own(t.Context(), anna, device(1))
	require.NoError(t, err)
}

func TestRegistry_ASenderThatWaitsADay(t *testing.T) {
	w := newWorld(t)
	c := w.copy()
	is := w.enrol(c, anna, 1)
	check := func() {
		t.Helper()
		require.NoError(t, c.Registry.Keep(t.Context()))
		require.NoError(t, c.Registry.Check(t.Context()))
	}
	check()
	require.False(t, w.told.isOn(PendingAlert))
	w.clock.Add(25 * time.Hour)
	check()
	require.Equal(t, []string{is.ID}, w.told.on[PendingAlert]["senders"])
	_, err := c.Approve(t.Context(), ben, is.ID, "", "")
	require.NoError(t, err)
	check()
	require.False(t, w.told.isOn(PendingAlert))
}

func TestState_AnEntryOfALaterVersion(t *testing.T) {
	w := newWorld(t)
	c := w.copy()
	is := w.enrol(c, anna, 1)
	later := func(act string, more ...record.Member) ledger.Entry {
		e, err := ledger.NewEntry(entry(act, is.ID, is.DeviceID, record.ObjectValue(text("kind", "system")), more...))
		require.NoError(t, err)
		return e
	}
	now, err := c.Registry.view()
	require.NoError(t, err)
	s := now.clone()
	_, err = s.fold(later("moved"), 9)
	require.Error(t, err)
	require.Equal(t, now, s, "it has no effect")
	_, err = s.fold(later("approved", text("class", "default"), text("why", "new")), 9)
	require.NoError(t, err)
	_, err = s.fold(later("classed", text("class", "long-180")), 10)
	require.ErrorIs(t, err, errMoved, "nothing waits that it could take back")
	_, err = s.fold(later("classed", text("class", "long-180"), record.Field("from", record.WholeValue(50))), 10)
	require.NoError(t, err)
	require.Equal(t, "default", s.senders[is.ID].ClassAt(49))
	require.Equal(t, "long-180", s.senders[is.ID].ClassAt(50))
	before, err := now.digest()
	require.NoError(t, err)
	after, err := s.digest()
	require.NoError(t, err)
	require.NotEqual(t, before, after)
}

func TestCaller_KeysAndWhomTheyActFor(t *testing.T) {
	for name, c := range map[string]struct {
		by   caller
		want string
	}{
		"a user": {anna, `{"kind":"person","ref":"r0"}`},
		"a key":  {caller{owner: persons.Person{ID: "k"}, key: &persons.Person{ID: "k"}}, `{"kind":"key","ref":"r1"}`},
		"a key for a user": {caller{owner: anna.owner, key: &persons.Person{ID: "k"}, forUser: true},
			`{"for":"r0","kind":"key","ref":"r1"}`},
	} {
		got, err := c.by.by([]string{"r0", "r1"}[:len(c.by.people())]).Canonical()
		require.NoError(t, err)
		require.Equal(t, c.want, string(got), name)
	}
}
