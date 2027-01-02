package ingest

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

// reviewedRows is the table of the reviews, in memory.
type reviewedRows struct {
	mu      sync.Mutex
	applied int64
	hash    string
	rows    []domain.Review
	emptied int
}

func (r *reviewedRows) Applied(context.Context) (int64, string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.applied, r.hash, nil
}

func (r *reviewedRows) Apply(_ context.Context, from, n int64, hash string, found []domain.Review) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.applied != from {
		return false, nil
	}
	r.applied, r.hash, r.rows = n, hash, append(r.rows, found...)
	return true, nil
}

func (r *reviewedRows) Newest(context.Context) (to int64, _ error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, is := range r.rows {
		if is.Scope == domain.ReviewTenant {
			to = max(to, is.To)
		}
	}
	return to, nil
}

func (r *reviewedRows) Empty(context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.applied, r.hash, r.rows, r.emptied = 0, "", nil, r.emptied+1
	return nil
}

func (w *world) past(d time.Duration) string {
	return w.clock.Now().Add(-d).UTC().Format(time.RFC3339Nano)
}

// Each scope gives one entry and one row, and the words lie beside the chain.
func TestReview_EachScope(t *testing.T) {
	w := newWaiting(t)
	run, _ := w.sent(2)
	is := w.sender()
	for i, of := range []struct {
		scope, sender, stream string
	}{{domain.ReviewTenant, "", ""}, {domain.ReviewSender, is.ID, ""}, {domain.ReviewStream, is.ID, run}} {
		got, err := w.c.Review(t.Context(), ben, ReviewAsked{Sender: of.sender, Stream: of.stream, From: w.past(2 * day), To: w.past(day),
			Result: domain.ReviewFindings, Text: "one login at night"})
		require.NoError(t, err, of.scope)
		require.Equal(t, of.scope, got.Scope)
		require.Len(t, w.reviewRows.rows, i+1)
		row := w.reviewRows.rows[i]
		require.Equal(t, domain.Review{Block: got.Block, Place: row.Place, Scope: of.scope, Device: got.Device, Stream: of.stream, From: got.From, To: got.To}, row)
		require.Equal(t, day.Microseconds(), row.To-row.From)
	}
	lines, _ := entriesOf(t, w.world, ledger.KindReview)
	require.Len(t, lines, 3)
	for _, line := range lines {
		require.NotContains(t, line, "login", "no word of a person is in the chain")
	}
	report := w.verified()
	require.Equal(t, 0, report.Exit(), report.Verdict())
}

// A refused review writes no entry and leaves no note.
func TestReview_Refused(t *testing.T) {
	w := newWaiting(t)
	run, _ := w.sent(2)
	before := len(w.store.names(""))
	for name, of := range map[string]struct {
		change func(r *ReviewAsked)
		code   string
	}{
		"no time":                {func(r *ReviewAsked) { r.From = "" }, "invalid_request"},
		"an end before its time": {func(r *ReviewAsked) { r.To = w.past(-day) }, "invalid_request"},
		"an end at the start":    {func(r *ReviewAsked) { r.To = r.From }, "invalid_request"},
		"another result":         {func(r *ReviewAsked) { r.Result = "fine" }, "invalid_request"},
		"no words":               {func(r *ReviewAsked) { r.Text = "" }, "invalid_request"},
		"a stream of nobody":     {func(r *ReviewAsked) { r.Stream = run }, "invalid_request"},
		"a sender nobody knows":  {func(r *ReviewAsked) { r.Sender = ids.New("snd") }, "sender_not_found"},
		"a stream nobody knows":  {func(r *ReviewAsked) { r.Sender, r.Stream = w.sender().ID, w.d.NewRun(t) }, "stream_not_found"},
	} {
		asked := ReviewAsked{From: w.past(2 * day), To: w.past(day), Result: domain.ReviewClean, Text: "nothing"}
		of.change(&asked)
		_, err := w.c.Review(t.Context(), ben, asked)
		require.Equal(t, of.code, codeOf(err), name)
	}
	lines, _ := entriesOf(t, w.world, ledger.KindReview)
	require.Empty(t, lines)
	require.Len(t, w.store.names(""), before)
}

// The alert comes on day 8 of 7, and a review ends it. One of a single sender does not.
func TestReview_TheAlertOfDayEight(t *testing.T) {
	w := newWaiting(t)
	k, ctx := w.c.Reviews, t.Context()
	on := func() bool {
		require.NoError(t, k.Keep(ctx))
		w.told.mu.Lock()
		defer w.told.mu.Unlock()
		_, on := w.told.on[ReviewAlert]
		return on
	}
	review := func(sender string) {
		_, err := w.c.Review(ctx, ben, ReviewAsked{Sender: sender, From: w.past(time.Hour), To: w.past(0), Result: domain.ReviewClean, Text: "nothing"})
		require.NoError(t, err)
	}
	// A block keeps microseconds, and the clock has more.
	w.clock.Add(30*day + 500*time.Nanosecond)
	require.False(t, on(), "the setting is off")
	w.reviewDays = 7
	require.True(t, on(), "nobody ever looked")
	review("")
	require.False(t, on())
	w.clock.Add(7 * day)
	require.False(t, on(), "day 7")
	w.clock.Add(day)
	require.True(t, on(), "day 8")
	review(w.sender().ID)
	require.True(t, on())
	review("")
	require.False(t, on())
}

// A table that knows another block than the store holds is made again.
func TestReview_TheTableOfAnotherStore(t *testing.T) {
	w := newWaiting(t)
	_, err := w.c.Review(t.Context(), ben, ReviewAsked{From: w.past(2 * day), To: w.past(day), Result: domain.ReviewClean, Text: "nothing"})
	require.NoError(t, err)
	right := w.reviewRows.rows
	for name, change := range map[string]func(){
		"another block under the number": func() { w.reviewRows.hash = "sha384:" + strings.Repeat("0", 96) },
		"no such block":                  func() { w.reviewRows.applied += 100 },
	} {
		w.reviewRows.rows = append([]domain.Review{{Block: 900, Scope: domain.ReviewTenant}}, right...)
		emptied := w.reviewRows.emptied
		change()
		require.NoError(t, w.c.Reviews.Keep(t.Context()), name)
		require.Equal(t, emptied+1, w.reviewRows.emptied, name)
		require.Equal(t, right, w.reviewRows.rows, name)
	}
}
