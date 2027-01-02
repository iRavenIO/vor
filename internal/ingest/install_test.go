package ingest

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/apitest"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/segment"
)

// installOf reads the batch of an installation log, with its lines changed first.
func installOf(t *testing.T, d *apitest.Sender, first, last int64, change func(i int, line map[string]any)) (Batch, error) {
	t.Helper()
	entries, seals := d.Entries(t, first, last)
	lines := make([][]byte, len(entries))
	for i, e := range entries {
		lines[i] = apitest.EntryLine(e)
		if change != nil {
			var line map[string]any
			require.NoError(t, json.Unmarshal(lines[i], &line))
			change(i, line)
			var err error
			lines[i], err = json.Marshal(line)
			require.NoError(t, err)
		}
	}
	return ReadBatch(apitest.BodyOf(d.Device, record.StreamInstall, apitest.InstallSchema, first, lines, seals), mostBytes)
}

func TestInstall_TheLogOfADevice(t *testing.T) {
	s := newSending(t)
	ctx := t.Context()
	took, err := s.c.Take(ctx, anna, batchOf(t, s.d, s.run, 1, 5))
	require.NoError(t, err)
	entries, _ := s.d.Entries(t, 1, 0)
	require.NotEmpty(t, entries)
	n := len(entries)

	// The log is taken and receipted as a stream of its own, and what is kept is what is hashed: the bodies.
	b, err := installOf(t, s.d, 1, 0, nil)
	require.NoError(t, err)
	first, err := s.c.Take(ctx, anna, b)
	require.NoError(t, err)
	require.Equal(t, Taken{Stream: record.StreamInstall, Accepted: n, Seq: int64(n), Hash: record.HashOf(entries[n-1].Body),
		Block: first.Block, Receipt: first.Receipt}, first)
	require.NotNil(t, first.Receipt)
	held := s.entries(t, ledger.KindSegment, record.StreamInstall)
	require.Len(t, held, 1)
	object, _ := held[0].Value.Get("object").Text()
	key, _ := held[0].Value.Get("key").Text()
	stream := segment.Stream{Owner: s.is.Owner, Device: s.is.DeviceID, ID: record.StreamInstall}
	kept, err := s.c.Segments.Read(ctx, stream, object, key)
	require.NoError(t, err)
	require.Equal(t, apitest.InstallSchema, kept.RecordSchema)
	for i, e := range entries {
		require.Equal(t, e.Body, kept.Records[i])
	}
	again, err := s.c.Take(ctx, anna, b)
	require.NoError(t, err)
	require.Equal(t, n, again.Repeated)
	require.Equal(t, first.Receipt, again.Receipt)

	// The device deletes the run and says so in its log. Vör takes the entry and deletes nothing.
	before := s.w.store.names("seg/")
	s.d.Delete(t, s.run)
	more, _ := s.d.Entries(t, int64(n)+1, 0)
	require.NotEmpty(t, more)
	kinds := map[string]bool{}
	for _, e := range more {
		kinds[e.Kind] = true
	}
	require.Contains(t, kinds, "tombstone")
	b, err = installOf(t, s.d, int64(n)+1, 0, nil)
	require.NoError(t, err)
	next, err := s.c.Take(ctx, anna, b)
	require.NoError(t, err)
	require.Equal(t, len(more), next.Accepted+next.Waiting)
	require.Subset(t, s.w.store.names("seg/"), before)
	require.Len(t, s.entries(t, ledger.KindSegment, s.run), 1)
	heads, _, _, err := s.c.Heads(ctx, anna, s.is.DeviceID, []string{s.run, record.StreamInstall}, nil)
	require.NoError(t, err)
	require.Equal(t, Head{Stream: s.run, Seq: 5, Hash: took.Hash, Block: took.Block}, heads[0])
	require.EqualValues(t, n+next.Accepted, heads[1].Seq)

	// Another log of the same device is another history of the stream.
	other, _ := s.log(t, "")
	b, err = installOf(t, other, 1, 0, nil)
	require.NoError(t, err)
	_, err = s.c.Take(ctx, anna, b)
	require.Equal(t, "stream_fork", codeOf(err))
	require.Equal(t, map[string]any{"seq": int64(1), "held": record.HashOf(entries[0].Body).String()}, detailsOf(t, err))
}

// Everything beside the body of an entry is a copy of what the body says.
func TestInstall_ALineThatIsNotItsBody(t *testing.T) {
	s := newSending(t)
	records, runSeals := s.d.Lines(t, s.run, 1, 5)
	s.d.Delete(t, s.run)
	entries, _ := s.d.Entries(t, 1, 0)
	last := len(entries) - 1
	require.NotNil(t, entries[last].RunID, "the last entry is about the run")
	other := "run_01J00000000000000000000000"
	for name, change := range map[string]func(line map[string]any){
		"kind":            func(line map[string]any) { line["kind"] = "key-made" },
		"ts":              func(line map[string]any) { line["ts"] = entries[last].Ts + 1 },
		"another run":     func(line map[string]any) { line["run_id"] = other },
		"no run":          func(line map[string]any) { delete(line, "run_id") },
		"hash":            func(line map[string]any) { line["hash"] = entries[0].Hash },
		"prev_hash":       func(line map[string]any) { line["prev_hash"] = entries[0].Hash },
		"id":              func(line map[string]any) { line["id"] = last + 2 },
		"schema":          func(line map[string]any) { line["schema"] = record.Schema },
		"one more member": func(line map[string]any) { line["seq"] = 1 },
		"no body":         func(line map[string]any) { line["body"] = "" },
	} {
		t.Run(name, func(t *testing.T) {
			_, err := installOf(t, s.d, 1, 0, func(i int, line map[string]any) {
				if i == last {
					change(line)
				}
			})
			require.Equal(t, "batch_refused envelope", reasonIn(err))
			require.EqualValues(t, last+1, detailsOf(t, err)["seq"])
		})
	}
	// An entry about no run that is sent as one about a run.
	require.Nil(t, entries[0].RunID)
	_, err := installOf(t, s.d, 1, 0, func(i int, line map[string]any) {
		if i == 0 {
			line["run_id"] = other
		}
	})
	require.Equal(t, "batch_refused envelope", reasonIn(err))

	// A record of a run sent as an entry, whole or as the body, and an entry sent as a record of a run.
	_, err = ReadBatch(apitest.BodyOf(s.d.Device, record.StreamInstall, apitest.InstallSchema, 1, records[:1], nil), mostBytes)
	require.Equal(t, "batch_refused envelope", reasonIn(err))
	as := entries[0]
	as.Body = records[0]
	as.Hash = record.HashOf(records[0]).String()
	_, err = ReadBatch(apitest.BodyOf(s.d.Device, record.StreamInstall, apitest.InstallSchema, 1, [][]byte{apitest.EntryLine(as)}, nil), mostBytes)
	require.Equal(t, "batch_refused envelope", reasonIn(err))
	entry, err := ReadBatch(apitest.Body(s.d.Device, s.run, 1, [][]byte{apitest.EntryLine(entries[0])}, nil), mostBytes)
	require.NoError(t, err, "a record is read when the caller is known")
	_, err = s.c.Take(t.Context(), anna, entry)
	require.Equal(t, "batch_refused envelope", reasonIn(err))

	// The header names the stream and the schema that belong together.
	_, err = ReadBatch(apitest.BodyOf(s.d.Device, s.run, apitest.InstallSchema, 1, [][]byte{apitest.EntryLine(entries[0])}, nil), mostBytes)
	require.Equal(t, "batch_refused schema", reasonIn(err))
	_, err = ReadBatch(apitest.Body(s.d.Device, record.StreamInstall, 1, records[:1], nil), mostBytes)
	require.Equal(t, "batch_refused schema", reasonIn(err))

	// A seal of a run proves nothing about the installation log, and a link that the seal does not reach is refused.
	lines := [][]byte{apitest.EntryLine(entries[0]), apitest.EntryLine(entries[1])}
	wrong, err := ReadBatch(apitest.BodyOf(s.d.Device, record.StreamInstall, apitest.InstallSchema, 1, lines, runSeals[:1]), mostBytes)
	require.NoError(t, err)
	_, err = s.c.Take(t.Context(), anna, wrong)
	require.Equal(t, "batch_refused seal", reasonIn(err))
	require.Empty(t, s.entries(t, ledger.KindSegment, record.StreamInstall))
}
