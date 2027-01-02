package index

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/vor/internal/domain"
)

// An end without a start raises one alert, however often it is looked for, and the alert ends with the finding.
func TestCompare_OneAlertForAFinding(t *testing.T) {
	w := newWorld(t)
	var asked [2]time.Time
	w.rows.asked = func(from, to time.Time) { asked = [2]time.Time{from, to} }
	sweep := func() {
		t.Helper()
		w.clock.Add(sweepEvery)
		require.NoError(t, w.x.Sweep(t.Context()))
	}
	sweep()
	require.Empty(t, w.alerts.on)
	require.Equal(t, []time.Duration{compareFor, compareAfter}, []time.Duration{w.clock.Now().Sub(asked[0]), w.clock.Now().Sub(asked[1])})

	w.rows.found = map[string][]domain.Finding{domain.Unstarted: {{Run: "run_a", Part: 2}}}
	sweep()
	require.Equal(t, map[string]any{"run": "run_a", "part": int64(2), "count": 1}, w.alerts.on[UnstartedAlert])
	require.EqualValues(t, 1, w.x.Found(domain.Unstarted))
	delete(w.alerts.on, UnstartedAlert)
	sweep()
	require.Empty(t, w.alerts.on, "it was told")

	w.rows.found[domain.Unstarted] = append(w.rows.found[domain.Unstarted], domain.Finding{Run: "run_b", Part: 1})
	w.rows.found[domain.Outside] = []domain.Finding{{Run: "run_a", Action: "mail.send"}}
	sweep()
	require.Equal(t, "run_b", w.alerts.on[UnstartedAlert]["run"])
	require.Equal(t, map[string]any{"run": "run_a", "action": "mail.send", "count": 1}, w.alerts.on[OutsideAlert])

	w.rows.found = nil
	sweep()
	require.Empty(t, w.alerts.on)
	require.Zero(t, w.x.Found(domain.Unstarted))
}

// Within a minute nothing is looked for again.
func TestCompare_OnceAMinute(t *testing.T) {
	w := newWorld(t)
	n := 0
	w.rows.asked = func(_, _ time.Time) { n++ }
	require.NoError(t, w.x.Sweep(t.Context()))
	require.Equal(t, 2, n, "once for each kind")
	w.clock.Add(sweepEvery - time.Second)
	require.NoError(t, w.x.Sweep(t.Context()))
	require.Equal(t, 2, n)
}
