package ingest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/vor/internal/apitest"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/segment"
	"github.com/stretchr/testify/require"
)

// sealOf signs a seal as a device would, with any keys and any word.
func sealOf(t *testing.T, signers []record.Signer, device, run string, head record.Hash, seq int64) []byte {
	t.Helper()
	text := func(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }
	signed, err := record.Sign(record.PrefixSeal, record.ObjectValue(text("schema", "aviary-seal/v1"), text("device_id", device),
		text("scope", record.ScopeRun), text("run_id", run), text("head", head.String()), record.Field("seq", record.WholeValue(seq)),
		record.Field("ts", record.WholeValue(time.Now().UnixMicro())), text("policy", string(record.PolicyHybrid))), signers...)
	require.NoError(t, err)
	return signed
}

func keysOfSigners(signers []record.Signer) record.Keys {
	var keys []record.PublicKey
	for _, s := range signers {
		keys = append(keys, s.Public())
	}
	return record.KeysOf(keys...)
}

// A stretch of a real log: every link and the seal hold, and each way to change it is named.
func TestBatch_LinksAndSeals(t *testing.T) {
	s := apitest.NewSender(t, testDevice, 1)
	run := s.NewRun(t)
	s.Add(t, run, 3)
	last := s.Seal(t, run)
	require.EqualValues(t, 5, last)
	records, seals := s.Lines(t, run, 1, last)
	require.NotEmpty(t, seals)
	keys := keysOfSigners(s.Signers)
	read := func(first int64, records, seals [][]byte) Batch {
		b, err := ReadBatch(apitest.Body(s.Device, run, first, records, seals), mostBytes)
		require.NoError(t, err)
		return b
	}
	whole := read(1, records, seals)

	prev, head, err := links(whole)
	require.NoError(t, err)
	require.True(t, prev.IsZero())
	require.Equal(t, record.HashOf(records[4]), head)
	newest, _, err := sealed(whole, keys, nil, prev)
	require.NoError(t, err)
	require.True(t, newest.found)
	require.EqualValues(t, 5, newest.seq)
	require.InDelta(t, time.Now().UnixMicro(), newest.ts, float64(time.Minute.Microseconds()))

	// A later stretch says itself what is before it.
	prev, head, err = links(read(3, records[2:], seals))
	require.NoError(t, err)
	require.Equal(t, record.HashOf(records[1]), prev)
	require.Equal(t, record.HashOf(records[4]), head)

	changed := func(i int) [][]byte {
		out := bytes.Split(bytes.Join(records, []byte{'\n'}), []byte{'\n'})
		was, is := "example.com", "example.org"
		if i == 4 {
			was, is = "heartbeat", "heartbeet" // the last record is the heartbeat
		}
		out[i] = bytes.Replace(out[i], []byte(was), []byte(is), 1)
		require.NotEqual(t, records[i], out[i])
		return out
	}
	for name, c := range map[string]struct {
		b    Batch
		want string
	}{
		"one changed byte":            {read(1, changed(2), seals), "batch_refused link"},
		"two records swapped":         {read(1, [][]byte{records[0], records[2], records[1], records[3], records[4]}, seals), "batch_refused link"},
		"one record dropped":          {read(1, [][]byte{records[0], records[1], records[3], records[4]}, seals), "batch_refused link"},
		"a wrong first number":        {read(2, records, seals), "batch_refused link"},
		"an object that is no record": {read(1, [][]byte{[]byte(`{"a":1}`)}, nil), "batch_refused envelope"},
		"a line that is no object":    {read(1, [][]byte{[]byte(`not a record`)}, nil), "batch_refused form"},
		"the log of another":          {Batch{Device: "0190a1b2-c3d4-4e5f-8a6b-000000000000", Stream: run, RecordSchema: record.Schema, First: 1, Records: records}, "batch_refused envelope"},
		"the log of another run":      {Batch{Device: s.Device, Stream: "run_01JABCDEFGHJKMNPQRSTVWXYZ0", RecordSchema: record.Schema, First: 1, Records: records}, "batch_refused envelope"},
		"a first that names none":     {read(2, [][]byte{records[0]}, nil), "batch_refused link"},
	} {
		_, _, err := links(c.b)
		require.Error(t, err, name)
		require.Equal(t, c.want, reasonIn(err), name)
	}

	// The last record changed: every link holds, and the seal does not.
	last4 := changed(4)
	_, _, err = links(read(1, last4, seals))
	require.NoError(t, err)
	_, _, err = sealed(read(1, last4, seals), keys, nil, prev)
	require.Equal(t, "batch_refused hash", reasonIn(err))

	other := apitest.SignersOf(t, 2)
	head5 := record.HashOf(records[4])
	for name, seal := range map[string][]byte{
		"a seal of other keys":            sealOf(t, other, s.Device, run, head5, 5),
		"only the ECDSA signature":        sealOf(t, s.Signers[1:], s.Device, run, head5, 5),
		"only the ML-DSA signature":       sealOf(t, s.Signers[:1], s.Device, run, head5, 5),
		"a seal of another device":        sealOf(t, s.Signers, "0190a1b2-c3d4-4e5f-8a6b-000000000000", run, head5, 5),
		"a seal of another run":           sealOf(t, s.Signers, s.Device, "run_01JABCDEFGHJKMNPQRSTVWXYZ0", head5, 5),
		"a seal beyond the batch":         sealOf(t, s.Signers, s.Device, run, head5, 6),
		"a seal that is no seal":          []byte("aviary-seal/v1\n{}"),
		"a seal of no record":             sealOf(t, s.Signers, s.Device, run, head5, 0),
		"one byte of the seal changed":    append(bytes.Clone(seals[len(seals)-1][:len(seals[len(seals)-1])-2]), 'x', '}'),
		"a policy in the place of a seal": sealStatement(t, s.Signers, s.Device),
	} {
		_, _, err := sealed(read(1, records, [][]byte{seal}), keys, nil, prev)
		require.Error(t, err, name)
		require.Equal(t, "batch_refused seal", reasonIn(err), name)
	}
	_, _, err = sealed(read(1, records, [][]byte{sealOf(t, s.Signers, s.Device, run, record.HashOf(records[0]), 5)}), keys, nil, prev)
	require.Equal(t, "batch_refused hash", reasonIn(err), "a seal with another head")

	// No seal is no fault: the records wait. A seal of a record before the last covers up to that record.
	newest, _, err = sealed(read(1, records, nil), keys, nil, prev)
	require.NoError(t, err)
	require.False(t, newest.found)
	newest, _, err = sealed(read(1, records, [][]byte{sealOf(t, s.Signers, s.Device, run, record.HashOf(records[3]), 4)}), keys, nil, prev)
	require.NoError(t, err)
	require.Equal(t, int64(4), newest.seq)

	// A good seal beside one of a record inside the stretch, and one of the record before it. The newest counts.
	first := record.HashOf(records[0])
	newest, _, err = sealed(read(2, records[1:], [][]byte{seals[len(seals)-1], sealOf(t, s.Signers, s.Device, run, first, 1),
		sealOf(t, s.Signers, s.Device, run, record.HashOf(records[2]), 3)}), keys, nil, first)
	require.NoError(t, err)
	require.Equal(t, int64(5), newest.seq)
	// The seal of the record before the batch alone: it covers what waits, and it must name the hash that the batch names.
	newest, _, err = sealed(read(2, records[1:], [][]byte{sealOf(t, s.Signers, s.Device, run, first, 1)}), keys, nil, first)
	require.NoError(t, err)
	require.Equal(t, covering{seq: 1, ts: newest.ts, found: true, line: newest.line}, newest)
	require.NotEmpty(t, newest.line)
	_, _, err = sealed(read(2, records[1:], [][]byte{sealOf(t, s.Signers, s.Device, run, head5, 1)}), keys, nil, first)
	require.Equal(t, "batch_refused hash", reasonIn(err), "a seal of the record before, with another hash")
	_, _, err = sealed(read(3, records[2:], [][]byte{sealOf(t, s.Signers, s.Device, run, first, 1), seals[len(seals)-1]}), keys, nil, record.HashOf(records[1]))
	require.Equal(t, "batch_refused seal", reasonIn(err), "a seal far below the stretch")
}

// sealStatement is another signed form of the same keys, a policy: it must not pass as a seal.
func sealStatement(t *testing.T, signers []record.Signer, device string) []byte {
	t.Helper()
	text := func(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }
	signed, err := record.Sign(record.PrefixPolicy, record.ObjectValue(text("schema", "forseti-policy/v1"), text("device_id", device)), signers...)
	require.NoError(t, err)
	return signed
}

// troubled is an object store whose segments can be refused.
type troubled struct {
	*memory
	down bool
}

func (s *troubled) PutIfAbsent(ctx context.Context, key string, r io.Reader, size int64) (bool, error) {
	if s.down && strings.HasPrefix(key, "seg/") {
		return false, errors.New("the object store is stopped")
	}
	return s.memory.PutIfAbsent(ctx, key, r, size)
}

// late is a ledger that says once that another was first, after the segment was written.
type late struct {
	Appender
	drops int
	// fails refuses every entry, as a ledger that is away does.
	fails bool
}

func (l *late) Append(ctx context.Context, entries ...record.Value) (*ledger.Receipt, error) {
	if l.fails {
		return nil, errors.New("the ledger is away")
	}
	if l.drops > 0 {
		l.drops--
		return nil, ledger.ErrDropped
	}
	return l.Appender.Append(ctx, entries...)
}

func codeOf(err error) string {
	var e *errs.Error
	if errors.As(err, &e) {
		return e.Code
	}
	return fmt.Sprint(err)
}

// A batch from the first record to the receipt, with a store that stops, a ledger that was taken first and the limits of
// a sender.
func TestTake(t *testing.T) {
	w := newWorld(t)
	c := w.copy()
	objects := &troubled{memory: w.store}
	chain := &late{Appender: c.people.l}
	c.Segments = segment.New(segment.Options{Sealed: objects, Working: objects, Sealer: noSeal{}, Clock: w.clock, Tenant: "tnt_one"})
	c.Chain, c.Alerts, c.MaxBatch = chain, w.told, func() int64 { return mostBytes }
	ctx := t.Context()
	is := w.enrol(c, anna, 1)
	d := apitest.NewSender(t, is.DeviceID, 11)
	run := d.NewRun(t)
	d.Add(t, run, 3)
	require.EqualValues(t, 5, d.Seal(t, run))
	d.Add(t, run, 2)
	require.EqualValues(t, 8, d.Seal(t, run))
	batch := func(first, last int64) Batch {
		b, err := ReadBatch(d.Batch(t, run, first, last), mostBytes)
		require.NoError(t, err)
		return b
	}
	segments := func() []string { return w.store.names("seg/") }

	_, err := c.Take(ctx, anna, batch(1, 5))
	require.Equal(t, "sender_pending", codeOf(err))
	_, err = c.Approve(ctx, ben, is.ID, "", "")
	require.NoError(t, err)
	_, err = c.Take(ctx, ben, batch(1, 5))
	require.Equal(t, "sender_not_found", codeOf(err), "the sender of another")
	_, err = c.Take(ctx, anna, batch(6, 8))
	require.Equal(t, "stream_gap", codeOf(err))
	var gap *errs.Error
	require.ErrorAs(t, err, &gap)
	require.Equal(t, map[string]any{"have": map[string]any{"seq": int64(0), "waiting": int64(0)}}, gap.Details)
	require.Empty(t, segments(), "nothing is written for a batch that is not held")

	// The store is away: no receipt, and after five minutes of it an alert.
	objects.down = true
	_, err = c.Take(ctx, anna, batch(1, 5))
	require.Equal(t, "store_unavailable", codeOf(err))
	require.NotContains(t, w.told.on, RefusingAlert)
	w.clock.Add(refusingAfter)
	_, err = c.Take(ctx, anna, batch(1, 5))
	require.Equal(t, "store_unavailable", codeOf(err))
	require.Contains(t, w.told.on, RefusingAlert)
	require.Empty(t, segments())

	// The store is back, and another copy was first at the ledger once: the batch is judged again, and the segment that
	// was written for the same head is the one that is entered. Nothing is an orphan.
	objects.down, chain.drops = false, 1
	took, err := c.Take(ctx, anna, batch(1, 5))
	require.NoError(t, err)
	require.NotContains(t, w.told.on, RefusingAlert)
	require.Zero(t, c.Orphans())
	require.Len(t, segments(), 1)
	records, _ := d.Lines(t, run, 1, 5)
	require.Equal(t, Taken{Stream: run, Accepted: 5, Seq: 5, Hash: record.HashOf(records[4]), Block: took.Block, Receipt: took.Receipt}, took)
	require.Len(t, took.Receipt.Entries, 1)
	entry, err := record.Read([]byte(took.Receipt.Entries[0]))
	require.NoError(t, err)
	object, _ := entry.Get("object").Text()
	require.Contains(t, segments(), object)
	require.NotContains(t, took.Receipt.Entries[0], `"class"`)

	// The same stretch again, a stretch that is not the next, and the next.
	_, err = c.Take(ctx, anna, batch(1, 5))
	require.Equal(t, "store_unavailable", codeOf(err), "without an index nobody can say that it is held")
	_, err = c.Take(ctx, anna, batch(7, 8))
	require.Equal(t, "stream_gap", codeOf(err))
	require.ErrorAs(t, err, &gap)
	require.Equal(t, map[string]any{"have": map[string]any{"seq": int64(5), "hash": took.Hash.String(), "waiting": int64(0)}}, gap.Details)

	// The ledger does not answer at all: the segment that was written is an orphan.
	chain.fails = true
	_, err = c.Take(ctx, anna, batch(6, 8))
	require.Error(t, err)
	require.EqualValues(t, 1, c.Orphans())
	require.Len(t, segments(), 2)
	chain.fails = false

	next, err := c.Take(ctx, anna, batch(6, 8))
	require.NoError(t, err)
	require.EqualValues(t, 8, next.Seq)
	require.Len(t, segments(), 3)
	heads, _, _, err := c.Heads(ctx, anna, is.DeviceID, []string{run}, nil)
	require.NoError(t, err)
	require.EqualValues(t, 8, heads[0].Seq)

	// 120 batches a minute for a sender, whatever becomes of them.
	w.clock.Add(time.Minute)
	bad := batch(6, 8)
	bad.First = 7
	for range batchesAMinute {
		_, err = c.Take(ctx, anna, bad)
		require.Equal(t, "batch_refused link", reasonIn(err))
	}
	_, err = c.Take(ctx, anna, bad)
	require.Equal(t, "rate_limited", codeOf(err))

	w.clock.Add(time.Minute)
	_, err = c.Retire(ctx, ben, is.ID, "lost")
	require.NoError(t, err)
	d.Add(t, run, 1)
	d.Seal(t, run)
	_, err = c.Take(ctx, anna, batch(9, 10))
	require.Equal(t, "sender_retired", codeOf(err))
	require.Len(t, segments(), 3)
}

// An act whose member is not what its form says is refused by the path of the member. One that has more is taken.
func TestBatch_AnActThatIsNotOfTheForm(t *testing.T) {
	all, err := os.ReadFile("../event/testdata/act-1.jsonl")
	require.NoError(t, err)
	lines := bytes.Split(bytes.TrimSpace(all), []byte("\n"))
	first, err := record.Read(lines[0])
	require.NoError(t, err)
	device, _ := first.Get("device_id").Text()
	stream, _ := first.Get("run_id").Text()
	b := Batch{Device: device, Stream: stream, RecordSchema: record.SchemaService, First: 1, Records: lines}
	_, _, err = links(b)
	require.NoError(t, err)
	b.Records = [][]byte{bytes.Replace(lines[0], []byte(`"attrs":{`), []byte(`"attrs":{"body":"Dear Anna",`), 1)}
	_, _, err = links(b)
	require.NoError(t, err)
	b.Records = [][]byte{bytes.Replace(lines[0], []byte(`"for":"usr_anna"`), []byte(`"for":"Dear Anna"`), 1)}
	_, _, err = links(b)
	require.Equal(t, "batch_refused member", reasonIn(err))
	require.Equal(t, map[string]any{"reason": "member", "seq": int64(1), "path": "attrs.for"}, detailsOf(t, err))
}
