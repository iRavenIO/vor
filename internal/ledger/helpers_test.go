package ledger

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/vor/internal/apitest"
	"github.com/iRavenIO/vor/internal/domain"
)

var (
	start   = time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	errDown = errors.New("the store is down")
)

// testSigners are a pair of keys that nobody else uses. They are the same in every run, so that the vectors hold.
func testSigners(t testing.TB) []record.Signer {
	t.Helper()
	a, err := record.NewSigner(record.AlgMLDSA87, bytes.Repeat([]byte{1}, 32))
	require.NoError(t, err)
	b, err := record.NewSigner(record.AlgECDSAP384, bytes.Repeat([]byte{2}, 48))
	require.NoError(t, err)
	return []record.Signer{a, b}
}

func testKeys(t testing.TB) record.Keys {
	t.Helper()
	var keys []record.PublicKey
	for _, s := range testSigners(t) {
		keys = append(keys, s.Public())
	}
	return record.KeysOf(keys...)
}

// memory is an object store that can fail.
type memory struct {
	mu      sync.Mutex
	objects map[string][]byte
	// failGet, when set, answers for a read of a key.
	failGet func(key string) error
	// afterPut, when set, answers for a write that was done.
	afterPut func(key string) error
	puts     int
	got      int
}

func newMemory() *memory { return &memory{objects: map[string][]byte{}} }

func (m *memory) Get(_ context.Context, key string) (io.ReadCloser, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.got++
	if m.failGet != nil {
		if err := m.failGet(key); err != nil {
			return nil, err
		}
	}
	b, ok := m.objects[key]
	if !ok {
		return nil, errs.New("not_found")
	}
	return io.NopCloser(bytes.NewReader(slices.Clone(b))), nil
}

// List gives two names at a time, so that every test also turns a page.
func (m *memory) List(_ context.Context, prefix, after string) ([]blob.Object, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []blob.Object
	for key, b := range m.objects {
		if strings.HasPrefix(key, prefix) && key > after {
			out = append(out, blob.Object{Key: key, Size: int64(len(b))})
		}
	}
	slices.SortFunc(out, func(a, b blob.Object) int { return strings.Compare(a.Key, b.Key) })
	return out[:min(len(out), 2)], nil
}

func (m *memory) PutIfAbsent(_ context.Context, key string, r io.Reader, _ int64) (bool, error) {
	b, err := io.ReadAll(r)
	if err != nil {
		return false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.objects[key]; ok {
		return false, nil
	}
	m.objects[key] = b
	m.puts++
	if m.afterPut != nil {
		if err := m.afterPut(key); err != nil {
			return false, err
		}
	}
	return true, nil
}

func (m *memory) set(key string, b []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if b == nil {
		delete(m.objects, key)
	} else {
		m.objects[key] = b
	}
}

func (m *memory) at(key string) []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.objects[key])
}

func (m *memory) gets() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.got
}

func (m *memory) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.objects)
}

type marks struct {
	mu   sync.Mutex
	mark *domain.Mark
	sets int
}

func (m *marks) Mark(context.Context) (domain.Mark, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.mark == nil {
		return domain.Mark{}, false, nil
	}
	return *m.mark, true, nil
}

func (m *marks) SetMark(_ context.Context, n domain.Mark) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sets++
	if m.mark == nil || n.Epoch > m.mark.Epoch || (n.Epoch == m.mark.Epoch && n.N > m.mark.N) {
		m.mark = &n
	}
	return nil
}

type alerts struct {
	mu   sync.Mutex
	told []string
}

func (a *alerts) add(s string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.told = append(a.told, s)
	return nil
}

func (a *alerts) Raise(_ context.Context, key string, _ map[string]any) error {
	return a.add("raised " + key)
}
func (a *alerts) Clear(_ context.Context, key string) error { return a.add("cleared " + key) }

func (a *alerts) all() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.told)
}

type world struct {
	store  *memory
	marks  *marks
	alerts *alerts
	clock  *testkit.FakeClock
	queue  *testkit.FakeQueue
	keys   record.Keys
	sign   []record.Signer
	t      testing.TB
}

func newWorld(t testing.TB) *world {
	t.Helper()
	c := testkit.Clock(start)
	return &world{store: newMemory(), marks: &marks{}, alerts: &alerts{}, clock: c, queue: testkit.Queue("tnt_one", c),
		keys: testKeys(t), sign: testSigners(t), t: t}
}

func (w *world) options() Options {
	return Options{Reader: Reader{Objects: w.store, Keys: func(_ context.Context, epoch int64) (record.Keys, error) {
		if epoch != 1 {
			return nil, nil
		}
		return w.keys, nil
	}}, Marks: w.marks, Alerts: w.alerts, Queue: w.queue, Clock: w.clock, Pairs: apitest.NewRing(w.t, w.sign, 11), Tenant: "tnt_one",
		Origin: "https://odin.test", Gather: func() time.Duration { return 0 }}
}

// run starts a copy and stops it at the end of the test.
func run(t testing.TB, l *Ledger) *Ledger {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	go l.Run(ctx)
	t.Cleanup(func() {
		cancel()
		<-l.done
	})
	return l
}

// The tests have two kinds of their own.
func init() {
	kinds["note"] = object{"kind": {form: words{"note"}}, "id": {form: id("not")}}
	kinds["load"] = object{"kind": {form: words{"load"}}, "data": {form: encoded{}}}
}

// note is an entry with an id that ends in the given letters, which are those of a ULID.
func note(end string) record.Value {
	return rawNote("not_" + strings.Repeat("0", 26-len(end)) + end)
}

func rawNote(id string) record.Value {
	return record.ObjectValue(record.Field("kind", record.TextValue("note")), record.Field("id", record.TextValue(id)))
}

// chain reads the whole ledger from block 1 and checks every link.
func chain(t testing.TB, r Reader) []*Block {
	t.Helper()
	var out []*Block
	require.NoError(t, r.after(context.Background(), 0, func(n int64) error {
		b, err := r.Block(context.Background(), n)
		if err != nil {
			return err
		}
		if n > 1 {
			last := out[len(out)-1]
			if err := b.Follows(last.Header, last.Hash); err != nil {
				return err
			}
		}
		out = append(out, b)
		return nil
	}))
	return out
}
