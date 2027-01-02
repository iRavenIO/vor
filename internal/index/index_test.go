package index

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/vor/internal/apitest"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/segment"
)

const device = "0192f0c4-0000-7000-8000-000000000001"

var owner = ids.New("vp")

var start = time.Date(2027, 1, 1, 10, 0, 0, 0, time.UTC)

// chain is a ledger in memory.
type chain struct {
	blocks []*ledger.Block
	fail   error
}

func (c *chain) Blocks(_ context.Context, n int64, each func(b *ledger.Block) error) error {
	if c.fail != nil {
		return c.fail
	}
	for _, b := range c.blocks {
		if b.N > n {
			if err := each(b); err != nil {
				return err
			}
		}
	}
	return nil
}

// segments gives the content of each object, or the error that is set for it.
type segments struct {
	content map[string]segment.Content
	fail    map[string]error
	streams []segment.Stream
}

func (s *segments) Read(_ context.Context, of segment.Stream, object, _ string) (segment.Content, error) {
	s.streams = append(s.streams, of)
	if err := s.fail[object]; err != nil {
		return segment.Content{}, err
	}
	c, ok := s.content[object]
	if !ok {
		return segment.Content{}, segment.ErrMissing
	}
	return c, nil
}

// rows is the index in memory. As the tables do, it replaces a row with the same key.
type rows struct {
	records  map[string]domain.IndexedRecord
	segments map[string]domain.IndexedSegment
	entries  map[string]domain.IndexedEntry
	acts     []domain.IndexedAct
	parts    []domain.IndexedPart
	found    map[string][]domain.Finding
	asked    func(from, to time.Time)
	writes   int
	fail     error
}

func newRows() *rows {
	return &rows{records: map[string]domain.IndexedRecord{}, segments: map[string]domain.IndexedSegment{}, entries: map[string]domain.IndexedEntry{}}
}

func (r *rows) Reached(context.Context) (int64, error) {
	if r.fail != nil {
		return 0, r.fail
	}
	var most int64
	for key := range r.entries {
		var n int64
		_, _ = fmt.Sscanf(key, "%d/", &n)
		most = max(most, n)
	}
	return most, nil
}

func (r *rows) Write(_ context.Context, b domain.IndexedBlock) error {
	if r.fail != nil {
		return r.fail
	}
	r.writes++
	for _, one := range b.Records {
		r.records[fmt.Sprintf("%s/%s/%d", one.Sender, one.Stream, one.Seq)] = one
	}
	r.acts, r.parts = append(r.acts, b.Acts...), append(r.parts, b.Parts...)
	for _, one := range b.Segments {
		r.segments[fmt.Sprintf("%s/%s/%d", one.Sender, one.Stream, one.First)] = one
	}
	for _, one := range b.Entries {
		r.entries[fmt.Sprintf("%d/%d", b.N, one.I)] = one
	}
	return nil
}

func (r *rows) Findings(_ context.Context, kind string, from, to time.Time, _ int) ([]domain.Finding, error) {
	if r.asked != nil {
		r.asked(from, to)
	}
	return r.found[kind], nil
}

func (r *rows) Empty(context.Context) error {
	if r.fail != nil {
		return r.fail
	}
	*r = *newRows()
	return nil
}

// known tells the owner of the senders of older blocks.
type known map[string]string

func (k known) Owner(_ context.Context, device string) (string, error) {
	if is, ok := k[device]; ok {
		return is, nil
	}
	return "", errors.New("the sender is not in the tables")
}

// told keeps the alerts that stand.
type told struct {
	on     map[string]map[string]any
	raised int
}

func (a *told) Raise(_ context.Context, key string, data map[string]any) error {
	a.on[key] = data
	a.raised++
	return nil
}

func (a *told) Clear(_ context.Context, key string) error {
	delete(a.on, key)
	return nil
}

type world struct {
	t      *testing.T
	chain  *chain
	store  *segments
	rows   *rows
	alerts *told
	clock  *testkit.FakeClock
	owners known
	x      *Indexer
	sender *apitest.Sender
	run    string
}

func newWorld(t *testing.T) *world {
	w := &world{t: t, chain: &chain{}, store: &segments{content: map[string]segment.Content{}, fail: map[string]error{}}, rows: newRows(),
		alerts: &told{on: map[string]map[string]any{}}, clock: testkit.Clock(start), owners: known{}}
	w.x = New(Options{Chain: w.chain, Segments: w.store, Rows: w.rows, Owners: w.owners, Alerts: w.alerts, Clock: w.clock})
	w.sender = apitest.NewSender(t, device, 1)
	w.run = w.sender.NewRun(t)
	return w
}

func str(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }

func number(name string, n int64) record.Member { return record.Field(name, record.WholeValue(n)) }

// block adds a block with these entries to the ledger.
func (w *world) block(entries ...record.Value) *ledger.Block {
	w.t.Helper()
	b := &ledger.Block{Header: ledger.Header{N: int64(len(w.chain.blocks)) + 1, At: w.clock.Now().UnixMicro()}}
	for _, v := range entries {
		e, err := ledger.NewEntry(v)
		require.NoError(w.t, err)
		require.True(w.t, e.Known(), string(e.Line))
		b.Entries = append(b.Entries, e)
	}
	w.chain.blocks = append(w.chain.blocks, b)
	return b
}

func hashOf(s string) string { return record.HashOf([]byte(s)).String() }

// segment makes the entry of a segment with the records from first to last of the run, and puts its content in the store.
func (w *world) segment(first, last int64) record.Value {
	w.t.Helper()
	records, _ := w.sender.Lines(w.t, w.run, first, last)
	object := fmt.Sprintf("seg/%s/%s/%012d-%012d-0123456789abcdef.seg", device, w.run, first, last)
	w.store.content[object] = segment.Content{RecordSchema: record.Schema, First: first, Last: last, Records: records}
	return record.ObjectValue(str("kind", ledger.KindSegment), str("device_id", device), str("stream", w.run),
		number("first", first), number("last", last), str("head", record.HashOf(records[len(records)-1]).String()),
		str("object", object), str("object_hash", hashOf("o")), str("plain_hash", hashOf("p")),
		str("key", "key/"+device+"/"+w.run+"/202701.key"), number("seal_seq", last), number("seal_ts", start.UnixMicro()))
}

func idle() record.Value { return record.ObjectValue(str("kind", "idle")) }

func TestSweep_TheRowsOfARun(t *testing.T) {
	w := newWorld(t)
	ctx := t.Context()
	w.owners[device] = owner
	w.sender.Add(t, w.run, 3)
	require.EqualValues(t, 5, w.sender.Seal(t, w.run))
	w.sender.Add(t, w.run, 2)
	require.EqualValues(t, 8, w.sender.Seal(t, w.run))
	w.block(w.segment(1, 5))
	w.block(idle(), w.segment(6, 8))

	require.NoError(t, w.x.Sweep(ctx))
	reached, err := w.rows.Reached(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 2, reached)
	require.Len(t, w.rows.records, 8)
	require.Len(t, w.rows.segments, 2)
	require.Len(t, w.rows.entries, 3)
	require.Equal(t, domain.IndexedEntry{I: 1, Kind: ledger.KindSegment, Sender: device, Stream: w.run}, w.rows.entries["2/1"])
	require.Equal(t, domain.IndexedEntry{I: 0, Kind: "idle"}, w.rows.entries["2/0"])
	require.Equal(t, segment.Stream{Owner: owner, Device: device, ID: w.run}, w.store.streams[0])

	lines, _ := w.sender.Lines(t, w.run, 1, 8)
	for i, line := range lines {
		row := w.rows.records[fmt.Sprintf("%s/%s/%d", device, w.run, i+1)]
		hash := record.HashOf(line)
		require.Equal(t, hash[:16], row.Hash16[:], i)
		require.EqualValues(t, i+1, row.Seq)
		require.InDelta(t, time.Now().UnixMicro(), row.Ts, float64(time.Hour.Microseconds()), i)
		require.NotEmpty(t, row.Kind, i)
		// No member of a row holds what a record says beyond the closed lists.
		require.NotContains(t, fmt.Sprintf("%+v", row), "example.com")
		require.NotContains(t, fmt.Sprintf("%+v", row), "GET")
	}
	third := w.rows.records[fmt.Sprintf("%s/%s/3", device, w.run)]
	require.Equal(t, [3]string{"net", "host.gateway", "ok"}, [3]string{third.Kind, third.Origin, third.Outcome})
	first := w.rows.segments[fmt.Sprintf("%s/%s/1", device, w.run)]
	require.Equal(t, [2]int64{1, 5}, [2]int64{first.First, first.Last})
	require.Equal(t, domain.DefaultClass, first.Class)
	require.EqualValues(t, 5, first.SealSeq)
	require.False(t, first.Ahead)

	// The same again changes nothing: there is nothing above the highest indexed block.
	before, writes := fmt.Sprintf("%v", w.rows), w.rows.writes
	require.NoError(t, w.x.Sweep(ctx))
	require.Equal(t, writes, w.rows.writes)
	// And a block that is written a second time stands once.
	again := New(Options{Chain: w.chain, Segments: w.store, Rows: &behind{rows: w.rows}, Owners: w.owners, Clock: w.clock})
	require.NoError(t, again.Sweep(ctx))
	require.Equal(t, writes+2, w.rows.writes)
	w.rows.writes = writes
	require.Equal(t, before, fmt.Sprintf("%v", w.rows))

	// Built again from the first block, every row is what it was.
	require.NoError(t, w.x.Reindex(ctx))
	w.rows.writes = writes
	require.Equal(t, before, fmt.Sprintf("%v", w.rows))
}

// behind is an index that says it has reached nothing, so every block is written again.
type behind struct{ *rows }

func (behind) Reached(context.Context) (int64, error) { return 0, nil }

// A record that has not the members of an event is indexed by its sequence and its hash alone, and a member that is no
// word of a closed list is left out.
func TestRead_OnlyClosedWords(t *testing.T) {
	w := newWorld(t)
	w.owners[device] = owner
	object := fmt.Sprintf("seg/%s/%s/%012d-%012d-0123456789abcdef.seg", device, w.run, 1, 4)
	lines := [][]byte{
		[]byte(`{"x":1}`),
		[]byte(`not JSON at all, but bytes of a record`),
		[]byte(`{"kind":"She left the company.","origin":"Anna Smith","outcome":"ok","ts":"yesterday"}`),
		[]byte(`{"kind":"tool","origin":"agent","outcome":"Refused","ts":1800000000000000,"summary":"a secret"}`),
	}
	w.store.content[object] = segment.Content{RecordSchema: "other/v1", First: 1, Last: 4, Records: lines}
	w.block(record.ObjectValue(str("kind", ledger.KindSegment), str("device_id", device), str("stream", w.run),
		number("first", 1), number("last", 4), str("head", hashOf("h")), str("object", object), str("object_hash", hashOf("o")),
		str("plain_hash", hashOf("p")), str("key", "key/"+device+"/"+w.run+"/202701.key"), number("seal_seq", 4),
		number("seal_ts", start.UnixMicro()), record.Field("ahead", record.BoolValue(true))))
	require.NoError(t, w.x.Sweep(t.Context()))
	require.Len(t, w.rows.records, 4)
	for i, line := range lines {
		row := w.rows.records[fmt.Sprintf("%s/%s/%d", device, w.run, i+1)]
		hash := record.HashOf(line)
		want := domain.IndexedRecord{Sender: device, Stream: w.run, Seq: int64(i + 1)}
		copy(want.Hash16[:], hash[:])
		if i == 2 {
			want.Outcome = "ok"
		}
		if i == 3 {
			want.Kind, want.Origin, want.Ts = "tool", "agent", 1800000000000000
		}
		require.Equal(t, want, row, i)
	}
	require.True(t, w.rows.segments[fmt.Sprintf("%s/%s/1", device, w.run)].Ahead)
	all := fmt.Sprintf("%+v", w.rows.records)
	for _, content := range []string{"Anna", "company", "secret", "yesterday", "Refused"} {
		require.NotContains(t, all, content)
	}
}

func TestSweep_TheOwnerOfASender(t *testing.T) {
	w := newWorld(t)
	ctx := t.Context()
	w.sender.Add(t, w.run, 3)
	require.EqualValues(t, 5, w.sender.Seal(t, w.run))
	w.block(w.segment(1, 5))

	// Neither a block nor the tables know the sender yet: the block is not indexed, and the next sweep meets it again.
	require.Error(t, w.x.Sweep(ctx))
	require.Empty(t, w.rows.entries)
	require.Empty(t, w.rows.records)
	w.owners[device] = owner
	require.NoError(t, w.x.Sweep(ctx))
	require.Len(t, w.rows.records, 5)

	// A sender that a block of this run enrolled is known from that block.
	other := newWorld(t)
	other.sender.Add(t, other.run, 3)
	other.sender.Seal(t, other.run)
	other.block(record.ObjectValue(str("kind", ledger.KindSender), str("act", "enrolled"), str("id", ids.New("snd")),
		str("device_id", device), record.Field("by", record.ObjectValue(str("kind", "system"))), str("owner", owner), str("sort", "device")),
		other.segment(1, 5))
	require.NoError(t, other.x.Sweep(ctx))
	require.Len(t, other.rows.records, 5)
	require.Equal(t, owner, other.store.streams[0].Owner)
}

func TestSweep_ASegmentThatDoesNotOpen(t *testing.T) {
	w := newWorld(t)
	ctx := t.Context()
	w.owners[device] = owner
	w.sender.Add(t, w.run, 3)
	require.EqualValues(t, 5, w.sender.Seal(t, w.run))
	w.sender.Add(t, w.run, 2)
	require.EqualValues(t, 8, w.sender.Seal(t, w.run))
	w.block(w.segment(1, 5))
	w.block(w.segment(6, 8))
	gone := fmt.Sprintf("seg/%s/%s/%012d-%012d-0123456789abcdef.seg", device, w.run, 1, 5)

	// The key of the first segment was destroyed: its entry is indexed, its records are not, and the index goes on.
	w.store.fail[gone] = segment.ErrKeyGone
	require.NoError(t, w.x.Sweep(ctx))
	require.Len(t, w.rows.segments, 2)
	require.Len(t, w.rows.records, 3)
	require.EqualValues(t, 1, w.x.Unread())
	require.Empty(t, w.alerts.on)

	// A store that does not answer: the block waits, and after five minutes of it the alert is raised.
	require.NoError(t, w.rows.Empty(ctx))
	w.store.fail[gone] = segment.ErrUnavailable
	require.ErrorIs(t, w.x.Sweep(ctx), segment.ErrUnavailable)
	require.Empty(t, w.rows.entries)
	require.Empty(t, w.alerts.on)
	w.clock.Add(behindAfter - time.Second)
	require.Error(t, w.x.Sweep(ctx))
	require.Empty(t, w.alerts.on)
	w.clock.Add(time.Second)
	require.Error(t, w.x.Sweep(ctx))
	require.Equal(t, map[string]any{"since": start.Format(time.RFC3339)}, w.alerts.on[BehindAlert])
	require.Error(t, w.x.Sweep(ctx))
	require.Equal(t, 1, w.alerts.raised)

	delete(w.store.fail, gone)
	require.NoError(t, w.x.Sweep(ctx))
	require.Empty(t, w.alerts.on)
	require.Len(t, w.rows.records, 8)
}

func TestSweep_TheIndexIsAway(t *testing.T) {
	w := newWorld(t)
	ctx := t.Context()
	w.owners[device] = owner
	w.block(idle())

	// The trace store does not answer: behind, and told after five minutes.
	w.rows.fail = errors.New("the trace store is stopped")
	require.Error(t, w.x.Sweep(ctx))
	w.clock.Add(behindAfter)
	require.Error(t, w.x.Sweep(ctx))
	require.Contains(t, w.alerts.on, BehindAlert)
	w.rows.fail = nil
	w.block(idle())
	require.NoError(t, w.x.Sweep(ctx))
	require.Empty(t, w.alerts.on)
	require.Len(t, w.rows.entries, 2)

	// No trace store is set: there is no index, and nothing is behind.
	w.rows.fail = domain.ErrNoIndex
	require.ErrorIs(t, w.x.Sweep(ctx), domain.ErrNoIndex)
	w.clock.Add(time.Hour)
	require.ErrorIs(t, w.x.Sweep(ctx), domain.ErrNoIndex)
	require.Empty(t, w.alerts.on)
	require.ErrorIs(t, w.x.Reindex(ctx), domain.ErrNoIndex)

	// The ledger cannot be read.
	w.rows.fail, w.chain.fail = nil, ledger.ErrBehind
	require.ErrorIs(t, w.x.Sweep(ctx), ledger.ErrBehind)
}

// An entry of a kind that this version does not know is in the table of the entries, and nothing else is read of it.
func TestRead_AKindOfALaterVersion(t *testing.T) {
	w := newWorld(t)
	e, err := ledger.NewEntry(record.ObjectValue(str("kind", "later"), str("device_id", device), str("stream", w.run), str("note", "free text")))
	require.NoError(t, err)
	shouting, err := ledger.NewEntry(record.ObjectValue(str("kind", "Not A Word")))
	require.NoError(t, err)
	w.chain.blocks = append(w.chain.blocks, &ledger.Block{Header: ledger.Header{N: 1, At: start.UnixMicro()}, Entries: []ledger.Entry{e, shouting}})
	require.NoError(t, w.x.Sweep(t.Context()))
	require.Equal(t, domain.IndexedEntry{I: 0, Kind: "later", Sender: device, Stream: w.run}, w.rows.entries["1/0"])
	require.Equal(t, domain.IndexedEntry{I: 1}, w.rows.entries["1/1"])
	require.Empty(t, w.rows.records)
	require.Empty(t, w.rows.segments)
}

// The name of a service's act is its kind in the index. Whom it concerned stays in the record.
func TestRead_TheLogOfAService(t *testing.T) {
	w := newWorld(t)
	w.owners[device] = owner
	lines, _ := apitest.ServiceLog(t, device, w.run, 3, apitest.SignersOf(t, 1)...)
	service := func(action string) []byte {
		return []byte(`{"action":"` + action + `","outcome":"ok","schema":"odin-event/v1","trust":"service"}`)
	}
	lines = append(lines, service("Anna Smith"), service(strings.Repeat("a", 65)))
	object := fmt.Sprintf("seg/%s/%s/%012d-%012d-0123456789abcdef.seg", device, w.run, 1, 5)
	w.store.content[object] = segment.Content{RecordSchema: record.SchemaService, First: 1, Last: 5, Records: lines}
	w.block(record.ObjectValue(str("kind", ledger.KindSegment), str("device_id", device), str("stream", w.run),
		number("first", 1), number("last", 5), str("head", hashOf("h")), str("object", object), str("object_hash", hashOf("o")),
		str("plain_hash", hashOf("p")), str("key", "key/"+device+"/"+w.run+"/202701.key"), number("seal_seq", 5),
		number("seal_ts", start.UnixMicro())))
	require.NoError(t, w.x.Sweep(t.Context()))
	row := func(seq int) domain.IndexedRecord { return w.rows.records[fmt.Sprintf("%s/%s/%d", device, w.run, seq)] }
	require.Equal(t, []string{"role.changed-by-an-administrator", "service", "ok"}, []string{row(1).Kind, row(1).Origin, row(1).Outcome})
	require.Equal(t, "relayed", row(3).Origin)
	require.NotZero(t, row(3).Ts)
	require.Empty(t, row(4).Kind)
	require.Empty(t, row(5).Kind)
	require.NotContains(t, fmt.Sprintf("%+v", w.rows.records), "usr_")
}

// An act is in the table of the acts by its ids and words. What the form does not name is counted and goes nowhere, and an act
// that is not of the form is a record like any other.
func TestRead_Acts(t *testing.T) {
	w := newWorld(t)
	w.owners[device] = owner
	all, err := os.ReadFile("../event/testdata/act-1.jsonl")
	require.NoError(t, err)
	lines := bytes.Split(bytes.TrimSpace(all), []byte("\n"))
	lines = append(lines, bytes.Replace(lines[0], []byte(`"attrs":{`), []byte(`"attrs":{"body":"Dear Anna",`), 1),
		bytes.Replace(lines[0], []byte(`"class":"write"`), []byte(`"class":"Dear Anna"`), 1))
	object := fmt.Sprintf("seg/%s/%s/%012d-%012d-0123456789abcdef.seg", device, w.run, 1, 5)
	w.store.content[object] = segment.Content{RecordSchema: record.SchemaService, First: 1, Last: 5, Records: lines}
	w.block(record.ObjectValue(str("kind", ledger.KindSegment), str("device_id", device), str("stream", w.run),
		number("first", 1), number("last", 5), str("head", hashOf("h")), str("object", object), str("object_hash", hashOf("o")),
		str("plain_hash", hashOf("p")), str("key", "key/"+device+"/"+w.run+"/202701.key"), number("seal_seq", 5),
		number("seal_ts", start.UnixMicro())))
	require.NoError(t, w.x.Sweep(t.Context()))
	require.Len(t, w.rows.records, 5)
	require.Len(t, w.rows.acts, 4)
	var results []string
	for i, a := range w.rows.acts {
		require.Equal(t, []any{device, w.run, int64(i + 1)}, []any{a.Sender, a.Stream, a.Seq})
		require.NotZero(t, a.Ts)
		results = append(results, a.Result)
	}
	require.Equal(t, []string{"sent", "held", "refused", "sent"}, results)
	require.True(t, w.rows.acts[1].Try)
	require.Equal(t, 1, w.rows.acts[3].Unknown)
	require.EqualValues(t, 1, w.x.UnknownMembers())
	require.NotContains(t, fmt.Sprintf("%+v", w.rows), "Dear")
}
