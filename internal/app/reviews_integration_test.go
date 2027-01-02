//go:build integration

package app

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/testkit"
	ingestion "github.com/iRavenIO/vor/internal/ingest"
	"github.com/iRavenIO/vor/internal/store"
)

// Two reviews with a week between them leave one gap of a week, one of the own sender is marked, and the alert follows the
// newest one of everything.
func TestReviews_AGapOfAWeek(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	admin := s.issuer.Token(t, map[string]any{"role": "admin"})
	owner := s.issuer.Token(t, map[string]any{"role": "admin", "sub": ids.New("usr")})
	c.device(t, owner, admin, deviceOne, 1)
	require.NoError(t, c.registry.Keep(t.Context()))
	id := s.read(t, "SELECT id FROM vor_sender")[0]
	const day = 24 * time.Hour
	now := time.Now().UTC().Truncate(time.Second)
	at := func(days int) string { return now.Add(-time.Duration(days) * day).Format(time.RFC3339) }
	review := func(token string, sender string, from, to int) {
		t.Helper()
		body := map[string]any{"from": at(from), "to": at(to), "result": "clean", "text": "nothing of note"}
		if sender != "" {
			body["sender"] = sender
		}
		status, answer := c.call(t, "POST", "/vor/v1/acts/reviews", token, body)
		require.Equal(t, 200, status, answer)
	}
	review(admin, "", 28, 21)
	review(admin, "", 14, 7)
	review(owner, id, 21, 18)
	review(admin, id, 5, 4)
	reader := s.issuer.Token(t, map[string]any{"role": "reader"})
	status, answer := c.call(t, "POST", "/vor/v1/acts/reviews", reader, map[string]any{"from": at(2), "to": at(1), "result": "clean", "text": "a"})
	require.Equal(t, [2]any{403, "forbidden"}, [2]any{status, answer["code"]})

	r := c.reading(t, c.index(t))
	stamp := func(days int) string { return now.Add(-time.Duration(days) * day).Format("2006-01-02T15:04:05.000Z") }
	period := "?from=" + at(28) + "&to=" + at(7)
	status, answer = r.call(t, "GET", "/vor/v1/reviews"+period, reader, nil)
	require.Equal(t, 200, status, answer)
	require.Equal(t, []any{map[string]any{"from": stamp(21), "to": stamp(14)}}, answer["gaps"])
	list := answer["reviews"].([]any)
	require.Len(t, list, 3)
	require.NotContains(t, list[0], "own")
	require.Equal(t, []any{true, id}, []any{list[2].(map[string]any)["own"], list[2].(map[string]any)["sender"]})
	status, answer = r.call(t, "GET", "/vor/v1/reviews"+period+"&sender="+id, reader, nil)
	require.Equal(t, 200, status, answer)
	require.Equal(t, []any{map[string]any{"from": stamp(18), "to": stamp(14)}}, answer["gaps"], "a review of the sender covers it too")
	status, answer = r.call(t, "GET", "/vor/v1/reviews?from="+at(6)+"&to="+at(3), reader, nil)
	require.Equal(t, 200, status, answer)
	require.Equal(t, false, answer["reviews"].([]any)[0].(map[string]any)["own"], "another person")
	status, answer = r.call(t, "GET", "/vor/v1/reviews?from="+at(20)+"&to="+at(15), reader, nil)
	require.Equal(t, 200, status, answer)
	require.Len(t, answer["reviews"], 1)

	time8 := testkit.Clock(now)
	alerts := &alerted{on: map[string]any{}}
	k := &ingestion.ReviewKeeper{Rows: &store.Reviews{DB: c.db, Tenant: c.stack.Tenant, Clock: clock.System{}}, Chain: c.reader, Alerts: alerts, Clock: time8,
		EveryDays: func() int64 { return 7 }}
	require.NoError(t, k.Keep(t.Context()))
	require.NotContains(t, alerts.on, ingestion.ReviewAlert, "day 7")
	time8.Add(day)
	require.NoError(t, k.Keep(t.Context()))
	require.Contains(t, alerts.on, ingestion.ReviewAlert, "day 8")
	review(admin, "", 7, 0)
	require.NoError(t, k.Keep(t.Context()))
	require.NotContains(t, alerts.on, ingestion.ReviewAlert)
}
