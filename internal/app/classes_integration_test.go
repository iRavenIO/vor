//go:build integration

package app

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/stretchr/testify/require"
)

// The owner makes a class, and then cannot delete what is in it. Rows that somebody changed in the tables change nothing of
// that. An admin makes no class and moves no sender.
func TestClasses_AFloorThatNobodyShortens(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	_, _, admin := s.tokens(t)
	owner := s.issuer.Token(t, map[string]any{"role": "owner"})
	d := c.device(t, owner, admin, deviceOne, 1)
	require.NoError(t, c.registry.Keep(t.Context()))
	id := s.read(t, "SELECT id FROM vor_sender")[0]
	put := func(name, token, key, body string) *http.Response {
		r, err := http.NewRequestWithContext(t.Context(), http.MethodPut, c.url+"/vor/v1/acts/retention/"+name, strings.NewReader(body))
		require.NoError(t, err)
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("Idempotency-Key", key)
		answer, err := http.DefaultClient.Do(r)
		require.NoError(t, err)
		return answer
	}
	refused := put("long", admin, ids.New("idk"), `{"min_days":180,"ground":"law"}`)
	_ = refused.Body.Close()
	require.Equal(t, 403, refused.StatusCode)
	move := "/vor/v1/acts/senders/" + id + "/class"
	status, answer := c.call(t, "POST", move, admin, map[string]any{"class": "long"})
	require.Equal(t, [2]any{403, "forbidden"}, [2]any{status, answer["code"]})

	// No delay, so that the test need not wait for it.
	key := ids.New("idk")
	status, body := testkit.CallTwice(t, func() *http.Response { return put("long", owner, key, `{"min_days":180,"ground":"law"}`) })
	require.Equal(t, 200, status, string(body))
	require.Len(t, s.read(t, "SELECT class FROM vor_class"), 1)
	status, answer = c.call(t, "POST", move, owner, map[string]any{"class": "long"})
	require.Equal(t, [2]any{200, "long"}, [2]any{status, answer["next_class"]}, answer)
	run := d.NewRun(t)
	d.Add(t, run, 2)
	status, answer, _ = c.post(t, owner, d.Batch(t, run, 1, d.Seal(t, run)))
	require.Equal(t, 200, status, answer)

	remove := func(c *sendingCopy) {
		t.Helper()
		status, answer := c.call(t, "POST", "/vor/v1/acts/senders/"+id+"/streams/"+run+"/delete", owner, map[string]any{"reason": "I want to"})
		require.Contains(t, []any{"retained", "state_unknown"}, answer["code"], answer)
		require.NotEqual(t, 200, status)
	}
	remove(c)
	require.NoError(t, c.registry.Keep(t.Context()))
	for _, sql := range []string{"UPDATE vor_class SET min_days = 0", "DELETE FROM vor_class", "UPDATE vor_class SET ground = 'policy'",
		"UPDATE vor_sender SET class = 'default', next_class = '', next_from = 0"} {
		_, err := s.db.Exec(t.Context(), rq.Stmt{SQL: sql})
		require.NoError(t, err)
		remove(c)
		require.NoError(t, c.service.Rules.Keep(t.Context()))
		remove(c)
	}
	// A copy that starts refuses everything until it has read the ledger.
	second := s.copy(t)
	require.Eventually(t, func() bool {
		_ = second.registry.Keep(t.Context()) // the service does it by itself
		status, answer := second.call(t, "POST", "/vor/v1/acts/senders/"+id+"/streams/"+run+"/delete", owner, map[string]any{"reason": "I want to"})
		require.NotEqual(t, 200, status)
		return answer["code"] == "retained"
	}, 30*time.Second, 200*time.Millisecond)
	require.Empty(t, s.tombstones(t))
	require.Equal(t, []string{"180"}, s.read(t, "SELECT CAST(min_days AS TEXT) FROM vor_class"), "the table is that of the ledger again")

	status, answer = c.reading(t, c.index(t)).call(t, "GET", "/vor/v1/retention", admin, nil)
	require.Equal(t, 200, status, answer)
	require.Len(t, answer["classes"], 3)
}
