package segment

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/sealer"
	"github.com/iRavenIO/odin/pkg/testkit"
)

var (
	start = time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	one   = Stream{Owner: "vp_01kdhs8c4e2v7m9qxw3tzr5b6n", Device: "0b7e1c52-7d0b-4c39-9a51-2f6f1f0a7c11", ID: "run_01KDHS8C4E2V7M9QXW3TZR5B6N"}
	two   = Stream{Owner: one.Owner, Device: one.Device, ID: Installation}
)

const tenant = "tnt_one"

type memory struct {
	mu      sync.Mutex
	objects map[string][]byte
	puts    []string
	// before is called with the lock held, before a write.
	before func(key string)
	// answer, when set, is what a write that was done answers.
	answer error
	down   bool
	// taken is when each object was written, by the clock now. Without a clock a listing tells no time.
	taken map[string]time.Time
	now   func() time.Time
	// page is how many objects a listing gives at once. 0 gives all.
	page int
}

func (m *memory) List(_ context.Context, prefix, after string) (out []blob.Object, _ error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.down {
		return nil, errs.New("store_unavailable")
	}
	for _, key := range slices.Sorted(maps.Keys(m.objects)) {
		if strings.HasPrefix(key, prefix) && key > after && (m.page == 0 || len(out) < m.page) {
			out = append(out, blob.Object{Key: key, Size: int64(len(m.objects[key])), Modified: m.taken[key]})
		}
	}
	return out, nil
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

func (m *memory) Get(_ context.Context, key string) (io.ReadCloser, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.down {
		return nil, errs.New("store_unavailable")
	}
	b, ok := m.objects[key]
	if !ok {
		return nil, errs.New("not_found")
	}
	return io.NopCloser(bytes.NewReader(slices.Clone(b))), nil
}

func (m *memory) PutIfAbsent(_ context.Context, key string, r io.Reader, _ int64) (bool, error) {
	b, err := io.ReadAll(r)
	if err != nil {
		return false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.before != nil {
		m.before(key)
	}
	m.puts = append(m.puts, key)
	if _, ok := m.objects[key]; ok {
		return false, nil
	}
	m.objects[key] = b
	if m.now != nil {
		if m.taken == nil {
			m.taken = map[string]time.Time{}
		}
		m.taken[key] = m.now()
	}
	return m.answer == nil, m.answer
}

func (m *memory) names(prefix string) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []string
	for key := range m.objects {
		if strings.HasPrefix(key, prefix) {
			out = append(out, key)
		}
	}
	slices.Sort(out)
	return out
}

// safe is a key service that remembers what it wrapped.
type safe struct {
	mu     sync.Mutex
	values map[string][]byte
	raw    [][]byte
	opens  int
	during func()
}

func (s *safe) Seal(_ context.Context, key string, plain []byte, aad string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	name := fmt.Sprintf("wrapped:%d", len(s.values))
	s.values[name+key+aad] = slices.Clone(plain)
	s.raw = append(s.raw, slices.Clone(plain))
	return name, nil
}

func (s *safe) Open(_ context.Context, key, sealed, aad string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.opens++
	if s.during != nil {
		s.during()
	}
	b, ok := s.values[sealed+key+aad]
	if !ok {
		return nil, sealer.ErrOpen
	}
	return slices.Clone(b), nil
}

type world struct {
	objects *memory
	// working is set in the test of the two areas.
	working *memory
	safe    *safe
	clock   *testkit.FakeClock
}

func newWorld() *world {
	return &world{objects: &memory{objects: map[string][]byte{}}, safe: &safe{values: map[string][]byte{}}, clock: testkit.Clock(start)}
}

func (w *world) store() *Store {
	working := w.working
	if working == nil {
		working = w.objects
	}
	return New(Options{Sealed: w.objects, Working: working, Sealer: w.safe, Clock: w.clock, Tenant: tenant})
}

func content(first int64, records ...string) Content {
	c := Content{RecordSchema: "aviary-record/v1", First: first, Last: first + int64(len(records)) - 1,
		Prev: record.HashOf([]byte("prev")), Head: record.HashOf([]byte("head")), Seals: [][]byte{[]byte(`{"seal":1}`), []byte(`{"seal":2}`)}}
	for _, r := range records {
		c.Records = append(c.Records, []byte(r))
	}
	return c
}

func TestWrite_ReadsBackTheSameLines(t *testing.T) {
	w := newWorld()
	// The lines are not even JSON: they are kept as they came.
	c := content(7, `{"b":1, "a":2}`, "\x00\xff not a text", " ")
	got, err := w.store().Write(t.Context(), Held, one, start, c)
	require.NoError(t, err)
	require.Regexp(t, `^seg/`+one.Device+`/`+one.ID+`/000000000007-000000000009-[0-9a-f]{16}\.seg$`, got.Object)
	require.Equal(t, "key/"+one.Device+"/"+one.ID+"/202612.key", got.Key)
	stored := w.objects.objects[got.Object]
	require.Equal(t, digest(stored), got.ObjectHash)
	clearForm, err := plain(one, c)
	require.NoError(t, err)
	require.Equal(t, digest(clearForm), got.PlainHash)
	require.Equal(t, "VOR1", string(stored[:4]))
	require.NotContains(t, string(stored), "not a text")

	back, err := w.store().Read(t.Context(), one, got.Object, got.Key)
	require.NoError(t, err)
	require.Equal(t, c, back)

	c.Seals = nil
	got, err = w.store().Write(t.Context(), Waiting, one, start, c)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(got.Object, "wait/"))
	back, err = w.store().Read(t.Context(), one, got.Object, got.Key)
	require.NoError(t, err)
	require.Empty(t, back.Seals)
	require.Equal(t, c.Records, back.Records)
}

func TestPlain_Form(t *testing.T) {
	c := content(1, `{"n":1}`)
	c.Prev = record.Hash{}
	got, err := plain(one, c)
	require.NoError(t, err)
	require.Equal(t, `{"device_id":"`+one.Device+`","first":1,"head":"`+c.Head.String()+`","last":1,"prev":"sha384:`+strings.Repeat("0", 96)+
		`","record_schema":"aviary-record/v1","schema":"vor-segment/v1","stream":"`+one.ID+`"}`+"\n"+`{"n":1}`+"\n"+`{"seal":1}`+"\n"+`{"seal":2}`+"\n", string(got))
}

func TestRead_RefusesWhatWasChangedOrMoved(t *testing.T) {
	w := newWorld()
	s := w.store()
	a, err := s.Write(t.Context(), Held, one, start, content(1, "a", "b"))
	require.NoError(t, err)
	b, err := s.Write(t.Context(), Held, two, start, content(1, "a", "b"))
	require.NoError(t, err)
	next, err := s.Write(t.Context(), Held, one, start.AddDate(0, 1, 0), content(1, "a", "b"))
	require.NoError(t, err)
	require.NotEqual(t, a.Key, next.Key)
	stored := w.objects.objects[a.Object]

	moved := strings.Replace(a.Object, "000000000002-", "000000000003-", 1)
	w.objects.objects[moved] = stored
	waiting := "wait" + strings.TrimPrefix(a.Object, "seg")
	w.objects.objects[waiting] = stored
	other := strings.Replace(a.Object, one.ID, two.ID, 1)
	w.objects.objects[other] = stored
	for name, c := range map[string]struct {
		s           Stream
		object, key string
	}{
		"another name":            {one, moved, a.Key},
		"another area":            {one, waiting, a.Key},
		"another stream":          {two, other, b.Key},
		"key of another stream":   {one, a.Object, b.Key},
		"key of another month":    {one, a.Object, next.Key},
		"object of another":       {one, b.Object, a.Key},
		"name with a way up":      {one, "seg/../ledger/000000000001.jsonl", a.Key},
		"key with a way up":       {one, a.Object, "key/" + one.folder() + "../202612.key"},
		"key that is no month":    {one, a.Object, "key/" + one.folder() + "202613.key"},
		"another owner of stream": {Stream{Owner: "vp_01kdhs8c4e2v7m9qxw3tzr5b6p", Device: one.Device, ID: one.ID}, a.Object, a.Key},
	} {
		_, err := s.Read(t.Context(), c.s, c.object, c.key)
		require.ErrorIs(t, err, ErrDamaged, name)
	}

	for _, at := range []int{0, 5, len(magic) + nonceSize, len(stored) - 1} {
		changed := slices.Clone(stored)
		changed[at] ^= 1
		w.objects.objects[a.Object] = changed
		_, err := s.Read(t.Context(), one, a.Object, a.Key)
		require.ErrorIs(t, err, ErrDamaged, "byte %d", at)
	}
	w.objects.objects[a.Object] = stored[:10]
	_, err = s.Read(t.Context(), one, a.Object, a.Key)
	require.ErrorIs(t, err, ErrDamaged)
	delete(w.objects.objects, a.Object)
	_, err = s.Read(t.Context(), one, a.Object, a.Key)
	require.ErrorIs(t, err, ErrMissing)
}

func TestRead_TheFormIsClosed(t *testing.T) {
	good, err := plain(one, content(1, "a", "b"))
	require.NoError(t, err)
	_, err = read(one, good)
	require.NoError(t, err)
	text := string(good)
	for name, changed := range map[string]string{
		"one more member":  strings.Replace(text, `"first":1`, `"extra":1,"first":1`, 1),
		"not canonical":    strings.Replace(text, `"first":1`, `"first": 1`, 1),
		"another schema":   strings.Replace(text, "vor-segment/v1", "vor-segment/v0", 1),
		"more records":     strings.Replace(text, `"last":2`, `"last":9`, 1),
		"last below first": strings.Replace(text, `"last":2`, `"last":0`, 1),
		"an empty line":    text + "\n",
		"line not whole":   text + "x",
		"no line":          "",
		"a header alone":   strings.SplitAfter(text, "\n")[0],
	} {
		_, err := read(one, []byte(changed))
		require.ErrorIs(t, err, ErrDamaged, name)
	}
	_, err = read(one, []byte(strings.Replace(text, "vor-segment/v1", "vor-segment/v2", 1)))
	require.ErrorIs(t, err, ErrNewer)
	require.NotErrorIs(t, err, ErrDamaged)
	_, err = read(two, good)
	require.ErrorIs(t, err, ErrDamaged)
}

func TestWrite_RefusesWhatIsNoSegment(t *testing.T) {
	w := newWorld()
	good := content(1, "a")
	change := func(f func(c *Content)) Content {
		c := content(1, "a")
		f(&c)
		return c
	}
	for name, c := range map[string]struct {
		area Area
		s    Stream
		c    Content
	}{
		"area":            {"ledger", one, good},
		"device":          {Held, Stream{one.Owner, "../x", one.ID}, good},
		"stream":          {Held, Stream{one.Owner, one.Device, "run_x/y"}, good},
		"owner":           {Held, Stream{"usr_01kdhs8c4e2v7m9qxw3tzr5b6n", one.Device, one.ID}, good},
		"no records":      {Held, one, change(func(c *Content) { c.Records = nil })},
		"too few records": {Held, one, change(func(c *Content) { c.Last = 2 })},
		"line feed":       {Held, one, change(func(c *Content) { c.Records[0] = []byte("a\nb") })},
		"empty record":    {Held, one, change(func(c *Content) { c.Records[0] = nil })},
		"empty seal":      {Held, one, change(func(c *Content) { c.Seals[0] = nil })},
		"no schema":       {Held, one, change(func(c *Content) { c.RecordSchema = "" })},
		"long schema":     {Held, one, change(func(c *Content) { c.RecordSchema = strings.Repeat("a", maxHeader) })},
		"below 0":         {Held, one, change(func(c *Content) { c.First, c.Last = -1, -1 })},
		"too large":       {Held, one, change(func(c *Content) { c.Records[0] = make([]byte, maxSize) })},
	} {
		_, err := w.store().Write(t.Context(), c.area, c.s, start, c.c)
		require.ErrorIs(t, err, ErrRefused, name)
	}
	_, err := w.store().Write(t.Context(), Held, one, time.Time{}, good)
	require.ErrorIs(t, err, ErrRefused)
	require.Empty(t, w.objects.puts)
}

func TestWrite_TwoBeginAStreamAtOnce(t *testing.T) {
	w := newWorld()
	first, second := w.store(), w.store()
	// The second makes its key between the look and the write of the first.
	var got Written
	var gotErr error
	once := false
	w.objects.before = func(string) {
		if once {
			return
		}
		once = true
		w.objects.mu.Unlock()
		got, gotErr = second.Write(context.Background(), Held, one, start, content(1, "of the second"))
		w.objects.mu.Lock()
	}
	mine, err := first.Write(t.Context(), Held, one, start, content(1, "of the first"))
	require.NoError(t, err)
	require.NoError(t, gotErr)
	require.Len(t, w.objects.names("key/"), 1)
	require.Len(t, w.safe.raw, 2, "both made a key, and one stayed")
	for object, want := range map[string]string{mine.Object: "of the first", got.Object: "of the second"} {
		c, err := w.store().Read(t.Context(), one, object, mine.Key)
		require.NoError(t, err)
		require.Equal(t, want, string(c.Records[0]))
	}
}

func TestWrite_ANameThatIsTaken(t *testing.T) {
	w := newWorld()
	taken := ""
	w.objects.before = func(key string) {
		if taken == "" && strings.HasPrefix(key, "seg/") {
			taken = key
			w.objects.objects[key] = []byte("of another")
		}
	}
	got, err := w.store().Write(t.Context(), Held, one, start, content(1, "a"))
	require.NoError(t, err)
	require.NotEqual(t, taken, got.Object)
	require.Equal(t, "of another", string(w.objects.objects[taken]))
}

func TestWrite_TheAnswerIsLost(t *testing.T) {
	w := newWorld()
	w.objects.answer = errors.New("the connection broke")
	got, err := w.store().Write(t.Context(), Held, one, start, content(1, "a"))
	require.NoError(t, err)
	_, err = w.store().Read(t.Context(), one, got.Object, got.Key)
	require.NoError(t, err)
}

func TestStore_IsAway(t *testing.T) {
	w := newWorld()
	got, err := w.store().Write(t.Context(), Held, one, start, content(1, "a"))
	require.NoError(t, err)
	w.objects.down = true
	_, err = w.store().Read(t.Context(), one, got.Object, got.Key)
	require.ErrorIs(t, err, ErrUnavailable)
	require.NotErrorIs(t, err, ErrKeyGone)
	_, err = w.store().Write(t.Context(), Held, one, start, content(2, "b"))
	require.ErrorIs(t, err, ErrUnavailable)
}

func TestKey_IsHeldForAMinuteAndGoneWithItsObject(t *testing.T) {
	w := newWorld()
	s := w.store()
	got, err := s.Write(t.Context(), Held, one, start, content(1, "a"))
	require.NoError(t, err)
	opens := w.safe.opens
	delete(w.objects.objects, got.Key)

	w.clock.Add(holdFor - time.Nanosecond)
	_, err = s.Read(t.Context(), one, got.Object, got.Key)
	require.NoError(t, err)
	require.Equal(t, opens, w.safe.opens)

	w.clock.Add(time.Nanosecond)
	_, err = s.Read(t.Context(), one, got.Object, got.Key)
	require.ErrorIs(t, err, ErrKeyGone)
	require.Empty(t, s.keys)
	_, err = w.store().Read(t.Context(), one, got.Object, got.Key)
	require.ErrorIs(t, err, ErrKeyGone)
}

func TestKey_OneForEachMonth(t *testing.T) {
	w := newWorld()
	s := w.store()
	// The month is that of UTC.
	lastDay := time.Date(2027, 1, 1, 0, 30, 0, 0, time.FixedZone("", 3600))
	first, err := s.Write(t.Context(), Held, one, lastDay, content(1, "december"))
	require.NoError(t, err)
	second, err := s.Write(t.Context(), Held, one, lastDay.Add(time.Hour), content(2, "january"))
	require.NoError(t, err)
	require.True(t, strings.HasSuffix(first.Key, "/202612.key"))
	require.True(t, strings.HasSuffix(second.Key, "/202701.key"))
	require.Equal(t, []string{first.Key, second.Key}, w.objects.names("key/"))
	delete(w.objects.objects, first.Key)
	_, err = w.store().Read(t.Context(), one, first.Object, first.Key)
	require.ErrorIs(t, err, ErrKeyGone)
	c, err := w.store().Read(t.Context(), one, second.Object, second.Key)
	require.NoError(t, err)
	require.Equal(t, "january", string(c.Records[0]))
}

func TestBound_NamesTheLedgerThePurposeAndTheMonth(t *testing.T) {
	s := newWorld().store()
	key := KeyName(one, start)
	require.Equal(t, "vor_stream_key/"+one.Owner+"/tnt_one/vor/key/"+one.Device+"/"+one.ID+"/202612.key", s.bound(one, key))
	object := "seg/" + one.folder() + "000000000001-000000000002-0123456789abcdef.seg"
	require.Equal(t, "tnt_one/vor/"+object+"\ntnt_one/vor/key/"+one.Device+"/"+one.ID+"/202612.key", s.place(object, key))
}

func TestStore_NeedsTheNameOfItsLedger(t *testing.T) {
	w := newWorld()
	got, err := w.store().Write(t.Context(), Held, one, start, content(1, "a"))
	require.NoError(t, err)
	puts := len(w.objects.puts)
	for _, name := range []string{"", "tnt_one/vor", "tnt_one\n"} {
		s := w.store()
		s.o.Tenant = name
		_, err := s.Write(t.Context(), Held, one, start, content(1, "a"))
		require.ErrorIs(t, err, ErrRefused, "%q", name)
		_, err = s.Read(t.Context(), one, got.Object, got.Key)
		require.ErrorIs(t, err, ErrRefused, "%q", name)
	}
	require.Len(t, w.objects.puts, puts)
}

// After the key object of a month is gone, a copy of it under any other name opens nothing.
func TestKey_OpensUnderItsOwnNameOnly(t *testing.T) {
	w := newWorld()
	s := w.store()
	december, err := s.Write(t.Context(), Held, one, start, content(1, "december"))
	require.NoError(t, err)
	next := start.AddDate(0, 1, 0)
	wrapped := w.objects.objects[december.Key]
	january, install := KeyName(one, next), KeyName(two, start)
	w.objects.objects[january] = wrapped
	w.objects.objects[install] = wrapped

	_, err = s.Write(t.Context(), Held, one, next, content(2, "january"))
	require.ErrorIs(t, err, ErrDamaged, "nothing is written under a key of another month")
	_, err = s.Write(t.Context(), Held, two, start, content(1, "install"))
	require.ErrorIs(t, err, ErrDamaged, "nothing is written under a key of another stream")

	other := w.store()
	other.o.Tenant = "tnt_two"
	_, err = other.key(t.Context(), one, december.Key)
	require.ErrorIs(t, err, ErrDamaged, "the key of another ledger")

	delete(w.objects.objects, december.Key)
	for _, s := range []*Store{w.store(), other} {
		_, err = s.Read(t.Context(), one, december.Object, december.Key)
		require.ErrorIs(t, err, ErrKeyGone)
		for _, name := range w.objects.names("key/") {
			for _, stream := range []Stream{one, two} {
				_, err = s.Read(t.Context(), stream, december.Object, name)
				require.ErrorIs(t, err, ErrDamaged, name)
				_, err = s.key(t.Context(), stream, name)
				require.ErrorIs(t, err, ErrDamaged, name)
			}
		}
	}
}

// Two months that were given the same data key still do not open the segments of each other.
func TestSegment_NamesItsMonth(t *testing.T) {
	w := newWorld()
	s := w.store()
	december, err := s.Write(t.Context(), Held, one, start, content(1, "a"))
	require.NoError(t, err)
	january := KeyName(one, start.AddDate(0, 1, 0))
	wrapped, err := w.safe.Seal(t.Context(), sealKey, w.safe.raw[0], s.bound(one, january))
	require.NoError(t, err)
	w.objects.objects[january] = []byte(wrapped)
	_, err = s.key(t.Context(), one, january)
	require.NoError(t, err)
	_, err = s.Read(t.Context(), one, december.Object, january)
	require.ErrorIs(t, err, ErrDamaged)
	_, err = s.Read(t.Context(), one, december.Object, december.Key)
	require.NoError(t, err)
}

func TestStore_TwoAreas(t *testing.T) {
	w := newWorld()
	w.working = &memory{objects: map[string][]byte{}}
	s := w.store()
	held, err := s.Write(t.Context(), Held, one, start, content(1, "a"))
	require.NoError(t, err)
	waiting, err := s.Write(t.Context(), Waiting, one, start, content(2, "b"))
	require.NoError(t, err)
	require.Equal(t, []string{held.Key, held.Object}, w.objects.names(""))
	require.Equal(t, []string{waiting.Object}, w.working.names(""))
	for _, got := range []Written{held, waiting} {
		_, err := w.store().Read(t.Context(), one, got.Object, got.Key)
		require.NoError(t, err)
	}
}

func TestDrop_ForgetsTheKeysOfOneStream(t *testing.T) {
	w := newWorld()
	s := w.store()
	a, err := s.Write(t.Context(), Held, one, start, content(1, "a"))
	require.NoError(t, err)
	b, err := s.Write(t.Context(), Held, two, start, content(1, "a"))
	require.NoError(t, err)
	delete(w.objects.objects, a.Key)
	delete(w.objects.objects, b.Key)
	s.Drop(one)
	_, err = s.Read(t.Context(), one, a.Object, a.Key)
	require.ErrorIs(t, err, ErrKeyGone)
	_, err = s.Read(t.Context(), two, b.Object, b.Key)
	require.NoError(t, err)
}

// A key that is on its way into memory while its stream is dropped does not stay there.
func TestDrop_WhileAKeyIsOpened(t *testing.T) {
	w := newWorld()
	got, err := w.store().Write(t.Context(), Held, one, start, content(1, "a"))
	require.NoError(t, err)
	s := w.store()
	w.safe.during = func() { s.Drop(one) }
	_, err = s.Read(t.Context(), one, got.Object, got.Key)
	require.NoError(t, err)
	require.Empty(t, s.keys)
}

func TestErrors_HoldNoKeyAndNoRecord(t *testing.T) {
	w := newWorld()
	s := w.store()
	got, err := s.Write(t.Context(), Held, one, start, content(1, "a private line"))
	require.NoError(t, err)
	var said []string
	add := func(err error) {
		require.Error(t, err)
		said = append(said, err.Error())
	}
	_, err = s.Read(t.Context(), two, got.Object, got.Key)
	add(err)
	w.objects.objects[got.Object][40] ^= 1
	_, err = s.Read(t.Context(), one, got.Object, got.Key)
	add(err)
	other := Stream{Owner: "vp_01kdhs8c4e2v7m9qxw3tzr5b6p", Device: one.Device, ID: one.ID}
	_, err = s.Read(t.Context(), other, got.Object, got.Key)
	add(err)
	_, err = s.Write(t.Context(), Held, one, start, content(1, "a private line\n"))
	add(err)
	all := strings.Join(said, "\n")
	require.NotContains(t, all, "private")
	for _, raw := range w.safe.raw {
		for _, form := range []string{string(raw), hex.EncodeToString(raw), base64.StdEncoding.EncodeToString(raw), fmt.Sprint(raw)} {
			require.False(t, strings.Contains(all, form), "a data key is in an error")
		}
	}
}

// The number of the form of a segment is what its schema ends with.
func TestForm_Number(t *testing.T) {
	require.Equal(t, family+strconv.Itoa(Form), schema)
}

func TestRemoveKeys_DestroysTheKeysOfOneStream(t *testing.T) {
	w := newWorld()
	s := w.store()
	first, err := s.Write(t.Context(), Held, one, start, content(1, "a"))
	require.NoError(t, err)
	second, err := s.Write(t.Context(), Held, one, start.AddDate(0, 1, 0), content(2, "b"))
	require.NoError(t, err)
	other := Stream{Owner: one.Owner, Device: one.Device, ID: Installation}
	kept, err := s.Write(t.Context(), Held, other, start, content(1, "c"))
	require.NoError(t, err)

	keys, err := s.Keys(t.Context(), one)
	require.NoError(t, err)
	require.Equal(t, []string{first.Key, second.Key}, keys)

	// Only the key of the first month goes. Its segment stays as bytes that nobody can read.
	gone, err := s.RemoveKeys(t.Context(), one, keys[:1])
	require.NoError(t, err)
	require.True(t, gone)
	_, err = s.Read(t.Context(), one, first.Object, first.Key)
	require.ErrorIs(t, err, ErrKeyGone)
	require.Contains(t, w.objects.names("seg/"), first.Object)
	_, err = s.Read(t.Context(), one, second.Object, second.Key)
	require.NoError(t, err)
	_, err = s.Read(t.Context(), other, kept.Object, kept.Key)
	require.NoError(t, err)
	// Again is the same.
	gone, err = s.RemoveKeys(t.Context(), one, keys[:1])
	require.NoError(t, err)
	require.True(t, gone)

	// A key of another stream is not taken.
	_, err = s.RemoveKeys(t.Context(), one, []string{kept.Key})
	require.ErrorIs(t, err, ErrRefused)
	// While the store is away nothing is said to be gone.
	w.objects.down = true
	gone, err = s.RemoveKeys(t.Context(), one, keys[1:])
	require.ErrorIs(t, err, ErrUnavailable)
	require.False(t, gone)
}
