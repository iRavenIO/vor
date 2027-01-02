//go:build integration

package app

import (
	"net/http"
	"strings"
	"testing"

	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/stretchr/testify/require"
)

// A hold on a sender stops the deletion of each of its streams, one on everything stops every deletion, and after the release
// they go. Only the owner and an admin set one.
func TestHolds_StopADeletion(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	_, _, admin := s.tokens(t)
	owner := s.issuer.Token(t, map[string]any{"role": "owner"})
	reader := s.issuer.Token(t, map[string]any{"role": "reader"})
	d := c.device(t, owner, admin, deviceOne, 1)
	var runs []string
	for range 2 {
		run := d.NewRun(t)
		d.Add(t, run, 2)
		status, answer, _ := c.post(t, owner, d.Batch(t, run, 1, d.Seal(t, run)))
		require.Equal(t, 200, status, answer)
		runs = append(runs, run)
	}
	require.NoError(t, c.registry.Keep(t.Context()))
	id := s.read(t, "SELECT id FROM vor_sender")[0]
	remove := func(run string) (int, map[string]any) {
		return c.call(t, "POST", "/vor/v1/acts/senders/"+id+"/streams/"+run+"/delete", owner, map[string]any{"reason": "the customer asked for it"})
	}
	twice := func(path, body string) (int, string) {
		key := ids.New("idk")
		status, b := testkit.CallTwice(t, func() *http.Response {
			r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, c.url+path, strings.NewReader(body))
			require.NoError(t, err)
			r.Header.Set("Authorization", "Bearer "+admin)
			r.Header.Set("Idempotency-Key", key)
			answer, err := http.DefaultClient.Do(r)
			require.NoError(t, err)
			return answer
		})
		return status, string(b)
	}

	status, answer := c.call(t, "POST", "/vor/v1/acts/holds", reader, map[string]any{"scope": "tenant", "reason": "a dispute"})
	require.Equal(t, [2]any{403, "forbidden"}, [2]any{status, answer["code"]})
	status, answer = c.call(t, "POST", "/vor/v1/acts/holds", admin, map[string]any{"scope": "sender", "reason": "a dispute"})
	require.Equal(t, [2]any{400, "invalid_request"}, [2]any{status, answer["code"]})
	require.Empty(t, s.read(t, "SELECT id FROM vor_hold"))

	for i, body := range []string{`{"scope":"sender","sender":"` + id + `","reason":"a dispute"}`, `{"scope":"tenant","reason":"a dispute"}`} {
		status, answer := twice("/vor/v1/acts/holds", body)
		require.Equal(t, 200, status, answer)
		standing := s.read(t, "SELECT id FROM vor_hold WHERE released_block = 0")
		require.Len(t, standing, 1, "the second call set no second hold")
		require.Contains(t, answer, standing[0])
		for _, run := range runs[i:] {
			status, refused := remove(run)
			require.Equal(t, [2]any{409, "held"}, [2]any{status, refused["code"]}, refused)
		}
		status, answer = twice("/vor/v1/acts/holds/"+standing[0]+"/release", `{"reason":"it is over"}`)
		require.Equal(t, 200, status, answer)
		status, gone := c.call(t, "POST", "/vor/v1/acts/holds/"+standing[0]+"/release", admin, map[string]any{"reason": "again"})
		require.Equal(t, [2]any{404, "hold_not_found"}, [2]any{status, gone["code"]})
		status, done := remove(runs[i])
		require.Equal(t, 200, status, done)
	}
	require.Len(t, s.tombstones(t), 2)

	x := c.index(t)
	status, answer = c.reading(t, x).call(t, "GET", "/vor/v1/holds", admin, nil)
	require.Equal(t, 200, status, answer)
	list := answer["holds"].([]any)
	require.Len(t, list, 2)
	for i, scope := range []string{"sender", "tenant"} {
		is := list[i].(map[string]any)
		require.Equal(t, [2]any{scope, "released"}, [2]any{is["scope"], is["state"]}, is)
	}
}
