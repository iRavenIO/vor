package app

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/testkit"
)

func TestAlerts_RaisedAndCleared(t *testing.T) {
	q := testkit.Queue("tnt_one", testkit.Clock(time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)))
	var told []string
	a := Alerts{Queue: q, Told: func(key, state string) { told = append(told, key+" "+state) }}
	require.NoError(t, a.Raise(t.Context(), "vor.ledger.damaged", map[string]any{"n": 7}))
	require.NoError(t, a.Clear(t.Context(), "vor.ledger.damaged"))
	raised, cleared := q.Sent("odin.vor.alert.raised"), q.Sent("odin.vor.alert.cleared")
	require.Len(t, raised, 1)
	require.JSONEq(t, `{"key":"vor.ledger.damaged","severity":"warning","data":{"n":7}}`, string(raised[0].Data))
	require.Len(t, cleared, 1)
	require.JSONEq(t, `{"key":"vor.ledger.damaged","severity":"warning","data":{}}`, string(cleared[0].Data))
	q.SetDown(true)
	require.Error(t, a.Raise(t.Context(), "vor.ledger.damaged", nil))
	require.Equal(t, []string{"vor.ledger.damaged raised", "vor.ledger.damaged cleared", "vor.ledger.damaged raised"}, told,
		"the ledger is told although the queue is away")
}
