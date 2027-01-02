//go:build integration

package app

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/apitest"
	"github.com/iRavenIO/vor/internal/ledger"
)

// entriesOf gives the entries of a kind that name a stream.
func (s *sending) entriesOf(t *testing.T, kind, stream string) (out []record.Record) {
	t.Helper()
	require.NoError(t, s.reader.Blocks(t.Context(), 0, func(b *ledger.Block) error {
		for _, e := range b.Entries {
			if name, _ := e.Value.Get("stream").Text(); e.Kind == kind && name == stream {
				r, err := record.Read(e.Line)
				require.NoError(t, err)
				out = append(out, r)
			}
		}
		return nil
	}))
	return out
}

// under lists the objects of a folder.
func (c *sendingCopy) under(t *testing.T, folder string) (out []string) {
	t.Helper()
	page, err := c.objects.List(t.Context(), folder, "")
	require.NoError(t, err)
	for _, o := range page {
		out = append(out, o.Key)
	}
	return out
}

// The same batch from 20 connections at once: every record is held once. Who comes after the first is told to come
// again, and is then answered with the receipt.
func TestRepeats_TwentyConnections(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	owner, _, admin := s.tokens(t)
	d := c.device(t, owner, admin, deviceOne, 1)
	x := c.index(t)
	c.service.Index = x.rows
	run := d.NewRun(t)
	d.Add(t, run, 3)
	last := d.Seal(t, run)
	body := d.Batch(t, run, 1, last)

	statuses := make([]int, 20)
	answers := make([]map[string]any, 20)
	var all sync.WaitGroup
	for i := range statuses {
		all.Go(func() { statuses[i], answers[i], _ = c.post(t, owner, body) })
	}
	all.Wait()
	taken := -1
	for i, status := range statuses {
		if status == 200 {
			require.Equal(t, -1, taken, "one answer says that the records are new")
			require.EqualValues(t, last, answers[i]["accepted"])
			require.EqualValues(t, 0, answers[i]["repeated"])
			taken = i
			continue
		}
		// The index has not read the block yet: nobody is told that the records are held.
		require.Equal(t, 503, status, answers[i])
		require.Equal(t, "store_unavailable", answers[i]["code"])
		require.Equal(t, "index", answers[i]["details"].(map[string]any)["store"])
	}
	require.NotEqual(t, -1, taken)
	segments := s.entriesOf(t, ledger.KindSegment, run)
	require.Len(t, segments, 1)
	object, _ := segments[0].Get("object").Text()
	require.Contains(t, c.under(t, "seg/"+deviceOne+"/"+run+"/"), object)

	require.NoError(t, x.indexer.Sweep(t.Context()))
	for i := range statuses {
		all.Go(func() { statuses[i], answers[i], _ = c.post(t, owner, body) })
	}
	all.Wait()
	for i, status := range statuses {
		require.Equal(t, 200, status, answers[i])
		require.EqualValues(t, 0, answers[i]["accepted"])
		require.EqualValues(t, last, answers[i]["repeated"])
		require.Equal(t, answers[taken]["receipt"], answers[i]["receipt"])
		require.Equal(t, answers[taken]["held"], answers[i]["held"])
	}
	require.Len(t, s.entriesOf(t, ledger.KindSegment, run), 1)
	require.Len(t, x.tables(t)["records"], int(last))
}

// Another history for held records. While the index is away nobody is told anything about them. With the index the second
// history is a fork: its evidence is kept, the first history stays, and the other streams of the sender go on.
func TestFork_AnotherHistory(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	owner, _, admin := s.tokens(t)
	d := c.device(t, owner, admin, deviceOne, 1)
	x := c.index(t)
	c.service.Index = x.rows
	ctx := t.Context()
	log := func(d *apitest.Sender, run string) {
		d.Add(t, run, 3)
		require.EqualValues(t, 5, d.Seal(t, run))
		d.Add(t, run, 2)
		require.EqualValues(t, 8, d.Seal(t, run))
		d.Add(t, run, 2)
		require.EqualValues(t, 11, d.Seal(t, run))
	}
	run := d.NewRun(t)
	log(d, run)
	other := apitest.NewSender(t, deviceOne, 1)
	other.Run(t, run)
	log(other, run)
	status, first, _ := c.post(t, owner, d.Batch(t, run, 1, 5))
	require.Equal(t, 200, status, first)
	status, second, _ := c.post(t, owner, d.Batch(t, run, 6, 8))
	require.Equal(t, 200, status, second)
	require.NoError(t, x.indexer.Sweep(ctx))
	before := s.entriesOf(t, ledger.KindSegment, run)
	objects := c.under(t, "seg/"+deviceOne+"/"+run+"/")

	// The trace store is away.
	x.away.Store(true)
	for _, from := range []*apitest.Sender{d, other} {
		status, answer, _ := c.post(t, owner, from.Batch(t, run, 1, 5))
		require.Equal(t, 503, status, answer)
		require.Equal(t, "store_unavailable", answer["code"])
		require.Equal(t, "index", answer["details"].(map[string]any)["store"])
		require.NotContains(t, answer, "repeated")
	}
	x.away.Store(false)
	require.Empty(t, s.entriesOf(t, ledger.KindFork, run))

	// It is back: the held history is answered with its receipt.
	status, answer, _ := c.post(t, owner, d.Batch(t, run, 1, 5))
	require.Equal(t, 200, status, answer)
	require.EqualValues(t, 5, answer["repeated"])
	require.Equal(t, second["receipt"], answer["receipt"], "of the block of the head")

	// Without a seal the other history proves nothing: refused, and after three times in a day somebody is told.
	for range 3 {
		require.False(t, s.alerts.stands("vor.sender.refused"))
		status, answer, _ = c.post(t, owner, unsealed(t, other, run, 9, 10))
		require.Equal(t, 422, status, answer)
		require.Equal(t, "link", answer["reason"])
	}
	require.True(t, s.alerts.stands("vor.sender.refused"))
	require.Empty(t, s.entriesOf(t, ledger.KindFork, run))

	// Sealed with the keys of the sender it is a fork at the first place that differs.
	events := s.events(t)
	held, _ := d.Lines(t, run, 1, 1)
	shown, _ := other.Lines(t, run, 1, 5)
	status, answer, _ = c.post(t, owner, other.Batch(t, run, 1, 5))
	require.Equal(t, 409, status, answer)
	require.Equal(t, "stream_fork", answer["code"])
	want := map[string]any{"seq": float64(1), "held": record.HashOf(held[0]).String()}
	require.Equal(t, want, answer["details"])
	forks := s.entriesOf(t, ledger.KindFork, run)
	require.Len(t, forks, 1)
	seen, _ := forks[0].Get("seen").Text()
	require.Equal(t, record.HashOf(shown[0]).String(), seen)
	evidence, _ := forks[0].Get("object").Text()
	require.Equal(t, []string{evidence}, c.under(t, "fork/"))
	body, err := c.objects.Get(ctx, evidence)
	require.NoError(t, err)
	sealed, err := io.ReadAll(body)
	require.NoError(t, err)
	require.NoError(t, body.Close())
	for _, line := range shown {
		require.False(t, bytes.Contains(sealed, line), "the evidence is sealed")
	}
	require.True(t, s.alerts.stands("vor.sender.forked"))
	// The events of the sender come in the order of its acts. That it forked is the last of them, and comes once.
	var told []string
	for late := time.After(30 * time.Second); len(told) == 0 || told[len(told)-1] != "vor.sender.forked"; {
		select {
		case m := <-events:
			told = append(told, m.Type)
		case <-late:
			t.Fatalf("no event says that the sender forked: %v", told)
		}
	}
	require.Equal(t, 1, strings.Count(strings.Join(told, " "), "vor.sender.forked"))

	// The first history is as it was, and the stream takes nothing more from either.
	require.Equal(t, before, s.entriesOf(t, ledger.KindSegment, run))
	require.Equal(t, objects, c.under(t, "seg/"+deviceOne+"/"+run+"/"))
	for _, from := range []*apitest.Sender{d, other} {
		status, answer, _ = c.post(t, owner, from.Batch(t, run, 9, 11))
		require.Equal(t, 409, status, answer)
		require.Equal(t, "stream_fork", answer["code"])
		require.Equal(t, want, answer["details"])
	}
	require.Len(t, s.entriesOf(t, ledger.KindFork, run), 1)

	// Another stream of the sender goes on, and the heads say which one forked.
	next := d.NewRun(t)
	d.Add(t, next, 1)
	upto := d.Seal(t, next)
	status, answer, _ = c.post(t, owner, d.Batch(t, next, 1, upto))
	require.Equal(t, 200, status, answer)
	require.EqualValues(t, upto, answer["accepted"])
	status, heads := c.call(t, "POST", "/vor/v1/ingest/senders/"+deviceOne+"/heads", owner, map[string]any{"streams": []string{run, next}})
	require.Equal(t, 200, status, heads)
	streams := heads["streams"].([]any)
	require.Equal(t, true, streams[0].(map[string]any)["forked"])
	require.NotContains(t, streams[1], "forked")
	require.EqualValues(t, upto, streams[1].(map[string]any)["seq"])

	// A copy that starts now reads the fork from the ledger, and the index holds its entry.
	c.stop()
	late := s.copy(t)
	status, answer, _ = late.post(t, owner, d.Batch(t, run, 9, 11))
	require.Equal(t, 409, status, answer)
	require.Equal(t, want, answer["details"])
	require.NoError(t, x.indexer.Sweep(ctx))
	named := 0
	for _, row := range x.tables(t)["ledger"] {
		if strings.Contains(row, " fork "+deviceOne+" "+run) {
			named++
		}
	}
	require.Equal(t, 1, named)
}

// A copy that is stopped between the segment and the block has entered nothing: the same batch again is new, and after it
// every record is held once.
func TestRepeats_StoppedBetweenSegmentAndBlock(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	owner, _, admin := s.tokens(t)
	d := c.device(t, owner, admin, deviceOne, 1)
	run := d.NewRun(t)
	d.Add(t, run, 3)
	last := d.Seal(t, run)
	body := d.Batch(t, run, 1, last)

	c.service.Between = func(step string) {
		if step == "copied" {
			panic(http.ErrAbortHandler) // the request ends here, as the program would
		}
	}
	r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, c.url+batches, bytes.NewReader(body))
	require.NoError(t, err)
	r.Header.Set("Authorization", "Bearer "+owner)
	r.Header.Set("Content-Type", "application/x-ndjson")
	answer, err := http.DefaultClient.Do(r)
	if err == nil {
		require.NotEqual(t, 200, answer.StatusCode)
		_ = answer.Body.Close()
	}
	require.Len(t, c.under(t, "seg/"+deviceOne+"/"+run+"/"), 1)
	require.Empty(t, s.entriesOf(t, ledger.KindSegment, run))
	c.stop()

	next := s.copy(t)
	x := next.index(t)
	next.service.Index = x.rows
	status, took, _ := next.post(t, owner, body)
	require.Equal(t, 200, status, took)
	require.EqualValues(t, last, took["accepted"])
	require.EqualValues(t, 0, took["repeated"])
	require.NoError(t, x.indexer.Sweep(t.Context()))
	status, again, _ := next.post(t, owner, body)
	require.Equal(t, 200, status, again)
	require.EqualValues(t, last, again["repeated"])
	require.Equal(t, took["receipt"], again["receipt"])
	segments := s.entriesOf(t, ledger.KindSegment, run)
	require.Len(t, segments, 1)
	object, _ := segments[0].Get("object").Text()
	require.Contains(t, next.under(t, "seg/"+deviceOne+"/"+run+"/"), object)
	require.Len(t, x.tables(t)["records"], int(last))
}

// The installation log of a device is a stream of its own. A tombstone in it deletes nothing.
func TestInstall_TakenAndReceipted(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	owner, _, admin := s.tokens(t)
	d := c.device(t, owner, admin, deviceOne, 1)
	x := c.index(t)
	c.service.Index = x.rows
	run := d.NewRun(t)
	d.Add(t, run, 3)
	last := d.Seal(t, run)
	status, answer, _ := c.post(t, owner, d.Batch(t, run, 1, last))
	require.Equal(t, 200, status, answer)
	objects := c.under(t, "seg/"+deviceOne+"/"+run+"/")

	// A line that says another kind than its body.
	entries, seals := d.Entries(t, 1, 0)
	require.NotEmpty(t, entries)
	lines := make([][]byte, len(entries))
	for i, e := range entries {
		lines[i] = apitest.EntryLine(e)
	}
	var line map[string]any
	require.NoError(t, json.Unmarshal(lines[0], &line))
	line["kind"] = "tombstone"
	wrong, err := json.Marshal(line)
	require.NoError(t, err)
	changed := append([][]byte{wrong}, lines[1:]...)
	status, answer, _ = c.post(t, owner, apitest.BodyOf(deviceOne, record.StreamInstall, apitest.InstallSchema, 1, changed, seals))
	require.Equal(t, 422, status, answer)
	require.Equal(t, "envelope", answer["reason"])
	require.Empty(t, s.entriesOf(t, ledger.KindSegment, record.StreamInstall))

	status, answer, _ = c.post(t, owner, d.InstallBatch(t, 1, 0))
	require.Equal(t, 200, status, answer)
	require.EqualValues(t, len(entries), answer["accepted"])
	require.NotEmpty(t, answer["receipt"])
	require.EqualValues(t, len(entries), c.stands(t, owner, deviceOne, record.StreamInstall))

	// The device ends the run, deletes it and says so. Vör holds the entry and every record of the run.
	d.Delete(t, run)
	more, _ := d.Entries(t, int64(len(entries))+1, 0)
	require.NotEmpty(t, more)
	status, answer, _ = c.post(t, owner, d.InstallBatch(t, int64(len(entries))+1, 0))
	require.Equal(t, 200, status, answer)
	require.EqualValues(t, len(more), answer["accepted"], "the device seals what it writes into its log")
	require.EqualValues(t, len(entries)+len(more), c.stands(t, owner, deviceOne, record.StreamInstall))
	require.EqualValues(t, last, c.stands(t, owner, deviceOne, run))
	require.Equal(t, objects, c.under(t, "seg/"+deviceOne+"/"+run+"/"))
	require.Len(t, s.entriesOf(t, ledger.KindSegment, run), 1)

	// The index knows the entries by their kinds, and the same entries again are repeats.
	require.NoError(t, x.indexer.Sweep(t.Context()))
	tombstones := 0
	for _, row := range x.tables(t)["records"] {
		if strings.Contains(row, deviceOne+" "+record.StreamInstall+" ") && strings.Contains(row, " tombstone") {
			tombstones++
		}
	}
	require.Equal(t, 1, tombstones)
	status, answer, _ = c.post(t, owner, d.InstallBatch(t, 1, 0))
	require.Equal(t, 200, status, answer)
	require.EqualValues(t, len(entries)+len(more), answer["repeated"])
}
