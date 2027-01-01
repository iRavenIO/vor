//go:build integration

package app

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/vor/internal/apitest"
)

const deviceThree = "0192f0c4-0000-7000-8000-000000000003"

// unsealed is the body of a stretch without any seal.
func unsealed(t *testing.T, d *apitest.Sender, run string, first, last int64) []byte {
	t.Helper()
	records, _ := d.Lines(t, run, first, last)
	return apitest.Body(d.Device, run, first, records, nil)
}

// waits lists the waiting segments of a stream, or of every stream of a sender.
func (c *sendingCopy) waits(t *testing.T, device, run string) (out []string) {
	t.Helper()
	prefix := "wait/" + device + "/"
	if run != "" {
		prefix += run + "/"
	}
	page, err := c.objects.List(t.Context(), prefix, "")
	require.NoError(t, err)
	for _, o := range page {
		out = append(out, o.Key)
	}
	return out
}

// named gives the objects that the entries of a receipt name, after the check that each is in the store under seg/.
func (c *sendingCopy) named(t *testing.T, answer map[string]any) (out []string) {
	t.Helper()
	receipt, ok := answer["receipt"].(map[string]any)
	require.True(t, ok, answer)
	for _, line := range receipt["entries"].([]any) {
		entry, err := record.Read([]byte(line.(string)))
		require.NoError(t, err)
		object, _ := entry.Get("object").Text()
		require.Regexp(t, "^seg/", object)
		body, err := c.objects.Get(t.Context(), object)
		require.NoError(t, err, "an entry names an object that is not in the store")
		require.NoError(t, body.Close())
		out = append(out, object)
	}
	return out
}

// A stretch of 12,000 records and 20 MiB between two seals, sent in parts: every part waits without a receipt, and the
// part with the seal gives one receipt for all.
func TestWaiting_AStretchLongerThanABatch(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	owner, _, admin := s.tokens(t)
	d := c.device(t, owner, admin, deviceOne, 1)
	run := d.NewRun(t)
	d.AddOf(t, run, 12000, 1440)
	last := d.Seal(t, run)
	require.EqualValues(t, 12002, last)
	size := 0
	for first := int64(1); first <= 9000; first += 3000 {
		body := unsealed(t, d, run, first, first+2999)
		size += len(body)
		status, answer, _ := c.post(t, owner, body)
		require.Equal(t, 200, status, answer)
		require.EqualValues(t, 0, answer["accepted"])
		require.EqualValues(t, 3000, answer["waiting"])
		require.NotContains(t, answer, "receipt")
		require.Equal(t, map[string]any{"seq": 0.0}, answer["held"])
		require.Empty(t, s.segments(t, run), "the ledger holds nothing of the stretch")
		require.Zero(t, c.stands(t, owner, deviceOne, run))
	}
	require.Len(t, c.waits(t, deviceOne, run), 3)
	status, heads := c.call(t, "POST", "/vor/v1/ingest/senders/"+deviceOne+"/heads", owner, map[string]any{"streams": []string{run}})
	require.Equal(t, 200, status, heads)
	require.EqualValues(t, 9000, heads["streams"].([]any)[0].(map[string]any)["waiting"])

	body := d.Batch(t, run, 9001, last)
	require.Greater(t, size+len(body), 20<<20)
	status, answer, _ := c.post(t, owner, body)
	require.Equal(t, 200, status, answer)
	require.EqualValues(t, 3002, answer["accepted"])
	require.EqualValues(t, 0, answer["waiting"])
	require.EqualValues(t, last, answer["held"].(map[string]any)["seq"])
	require.Len(t, c.named(t, answer), 4)
	entries := s.segments(t, run)
	require.Len(t, entries, 4)
	for i, want := range [][2]int64{{1, 3000}, {3001, 6000}, {6001, 9000}, {9001, last}} {
		first, _ := entries[i].Get("first").Whole()
		end, _ := entries[i].Get("last").Whole()
		sealSeq, _ := entries[i].Get("seal_seq").Whole()
		require.Equal(t, want, [2]int64{first, end})
		require.Equal(t, last, sealSeq)
	}
	require.Empty(t, c.waits(t, deviceOne, run), "after the receipt nothing of the stretch waits")
	require.EqualValues(t, last, c.stands(t, owner, deviceOne, run))
	require.Zero(t, c.service.Orphans())
}

// One sender that opens 50 streams without a seal is refused at the sender's limit, and another sender goes on. The
// limits are a thousandth of the real ones here: 50 streams of 30 KiB against 1 MiB for a sender.
func TestWaiting_TheLimitOfASender(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	c.service.MaxWaiting, c.service.MaxWaitingSender = func() int64 { return 64 << 10 }, func() int64 { return 1 << 20 }
	owner, _, admin := s.tokens(t)
	d := c.device(t, owner, admin, deviceOne, 1)
	refused := 0
	for i := range 50 {
		run := d.NewRun(t)
		d.AddOf(t, run, 15, 1600)
		status, answer, _ := c.post(t, owner, unsealed(t, d, run, 1, 16))
		if status == 200 {
			require.Zero(t, refused, "after the first refusal every new stream is refused")
			continue
		}
		require.Equal(t, 413, status, "%d: %v", i, answer)
		require.Equal(t, "batch_too_large", answer["code"])
		require.Equal(t, "waiting", answer["reason"])
		refused++
	}
	require.InDelta(t, 16, refused, 3)
	require.Len(t, c.waits(t, deviceOne, ""), 50-refused)

	other := c.device(t, owner, admin, deviceTwo, 2)
	run := other.NewRun(t)
	other.AddOf(t, run, 40, 1600)
	for _, first := range []int64{1, 17} {
		status, answer, _ := c.post(t, owner, unsealed(t, other, run, first, first+15))
		require.Equal(t, 200, status, answer)
	}
	// The limit of one stream.
	status, answer, _ := c.post(t, owner, unsealed(t, other, run, 33, 41))
	require.Equal(t, 413, status, answer)
	require.Equal(t, "waiting", answer["reason"])
	// The seal frees what waited.
	require.EqualValues(t, 42, other.Seal(t, run))
	status, answer, _ = c.post(t, owner, other.Batch(t, run, 33, 42))
	require.Equal(t, 200, status, answer)
	require.Len(t, c.named(t, answer), 3)
	require.Empty(t, c.waits(t, deviceTwo, ""))
}

// The waiting segments of a stream are removed while the batch with their seal is taken. Each time there is either one
// receipt for all, with every named object in the store, or a gap. Never an entry without its object.
func TestWaiting_RemovedWhileTheSealComes(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	owner, _, admin := s.tokens(t)
	receipts, gaps := 0, 0
	// A sender may send 120 batches a minute, so three senders share the work.
	for n, device := range []string{deviceOne, deviceTwo, deviceThree} {
		d := c.device(t, owner, admin, device, byte(n+1))
		run := d.NewRun(t)
		first := int64(1)
		for i := range 40 {
			d.Add(t, run, 2)
			last := d.Seal(t, run)
			status, answer, _ := c.post(t, owner, unsealed(t, d, run, first, last-1))
			require.Equal(t, 200, status, answer)
			require.Len(t, c.waits(t, device, run), 1)
			at := []string{"found", "copied", ""}[i%3]
			c.service.Between = func(step string) {
				if step != at {
					return
				}
				// This runs in the request: it reports and does not stop the test from there.
				page, err := c.objects.List(context.Background(), "wait/"+device+"/"+run+"/", "")
				if err != nil {
					t.Error(err)
				}
				for _, o := range page {
					if err := c.service.Segments.Remove(context.Background(), o.Key); err != nil {
						t.Error(err)
					}
				}
			}
			status, answer, _ = c.post(t, owner, d.Batch(t, run, last, last))
			c.service.Between = nil
			if at == "found" {
				require.Equal(t, 409, status, answer)
				require.Equal(t, "stream_gap", answer["code"])
				gaps++
				// The sender still holds the records: it sends the stretch from the held head again.
				status, answer, _ = c.post(t, owner, d.Batch(t, run, first, last))
				require.Equal(t, 200, status, answer)
				require.Len(t, c.named(t, answer), 1)
			} else {
				require.Equal(t, 200, status, answer)
				require.Len(t, c.named(t, answer), 2)
				receipts++
			}
			require.EqualValues(t, last, answer["held"].(map[string]any)["seq"])
			require.Empty(t, c.waits(t, device, run))
			first = last + 1
		}
		// Every entry of the run names an object that is in the store.
		for _, entry := range s.segments(t, run) {
			object, _ := entry.Get("object").Text()
			body, err := c.objects.Get(t.Context(), object)
			require.NoError(t, err)
			require.NoError(t, body.Close())
		}
		require.EqualValues(t, first-1, c.stands(t, owner, device, run))
	}
	require.Equal(t, 42, gaps)
	require.Equal(t, 78, receipts)
	require.Zero(t, c.service.Orphans())
}

// A waiting segment older than seven days is removed. A segment that an entry names never is.
func TestWaiting_RemovedAfterSevenDays(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	owner, _, admin := s.tokens(t)
	d := c.device(t, owner, admin, deviceOne, 1)
	run := d.NewRun(t)
	d.Add(t, run, 3)
	last := d.Seal(t, run)
	d.Add(t, run, 2)
	status, answer, _ := c.post(t, owner, d.Batch(t, run, 1, last+2))
	require.Equal(t, 200, status, answer)
	require.EqualValues(t, 2, answer["waiting"])
	held := c.named(t, answer)
	require.Len(t, c.waits(t, deviceOne, run), 1)

	// The clock of the service alone moves: the store says when it took each object.
	system := c.service.Clock
	defer func() { c.service.Clock = system }()
	c.service.Clock = testkit.Clock(time.Now().Add(7*24*time.Hour - time.Hour))
	c.service.Sweep(t.Context())
	require.Len(t, c.waits(t, deviceOne, run), 1)
	require.Zero(t, c.service.Aged())
	c.service.Clock = testkit.Clock(time.Now().Add(7*24*time.Hour + time.Hour))
	c.service.Sweep(t.Context())
	require.Empty(t, c.waits(t, deviceOne, run))
	require.EqualValues(t, 1, c.service.Aged())
	c.service.Clock = testkit.Clock(time.Now().Add(1000 * 24 * time.Hour))
	c.service.Sweep(t.Context())
	require.Equal(t, held, c.named(t, answer), "a named segment is never removed")
	c.service.Clock = system
	require.EqualValues(t, last, c.stands(t, owner, deviceOne, run))
}
