//go:build integration

package app

import (
	"testing"

	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/stretchr/testify/require"
)

// With the setting on one person cannot delete, two can, and the entry names both. An admin confirms and deletes nothing
// alone. What nobody confirms ends.
func TestAsked_TwoPersonsDelete(t *testing.T) {
	s := prepare(t).sending(t)
	s.twoPersons = true
	c := s.copy(t)
	_, _, admin := s.tokens(t)
	owner := s.issuer.Token(t, map[string]any{"role": "owner"})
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
	act := func(run string) string { return "/vor/v1/acts/senders/" + id + "/streams/" + run + "/delete" }
	why := map[string]any{"reason": "the customer asked for it"}

	status, answer := c.call(t, "POST", act(runs[0]), admin, why)
	require.Equal(t, [2]any{403, "forbidden"}, [2]any{status, answer["code"]})
	status, answer = c.call(t, "POST", act(runs[0]), owner, why)
	require.Equal(t, [2]any{202, "asked"}, [2]any{status, answer["state"]}, answer)
	asked := answer["id"].(string)
	status, answer = c.call(t, "POST", act(runs[0]), owner, why)
	require.Equal(t, [2]any{202, asked}, [2]any{status, answer["id"]}, answer)
	require.Empty(t, s.tombstones(t))
	require.NotContains(t, s.read(t, "SELECT sealed FROM vor_asked")[0], "customer")

	confirm := "/vor/v1/acts/deletions/" + asked + "/confirm"
	status, answer = c.call(t, "POST", confirm, owner, nil)
	require.Equal(t, [2]any{409, "same_person"}, [2]any{status, answer["code"]})
	status, answer = c.call(t, "POST", confirm, s.issuer.Token(t, map[string]any{"role": "developer"}), nil)
	require.Equal(t, [2]any{403, "forbidden"}, [2]any{status, answer["code"]})
	require.Empty(t, s.tombstones(t))
	status, answer = c.call(t, "POST", confirm, admin, nil)
	require.Equal(t, [2]any{200, "removed"}, [2]any{status, answer["state"]}, answer)
	stones := s.tombstones(t)
	require.Len(t, stones, 1)
	by, _ := stones[0].Value.Get("by").Get("ref").Text()
	second, _ := stones[0].Value.Get("second").Get("ref").Text()
	require.NotEmpty(t, by)
	require.NotEmpty(t, second)
	require.NotEqual(t, by, second)
	status, answer = c.call(t, "POST", confirm, admin, nil)
	require.Equal(t, [2]any{404, "deletion_not_found"}, [2]any{status, answer["code"]})

	status, answer = c.call(t, "POST", act(runs[1]), owner, why)
	require.Equal(t, 202, status, answer)
	_, err := s.db.Exec(t.Context(), rq.Stmt{SQL: "UPDATE vor_asked SET ends_at = 1"})
	require.NoError(t, err)
	status, answer = c.call(t, "POST", "/vor/v1/acts/deletions/"+answer["id"].(string)+"/confirm", admin, nil)
	require.Equal(t, [2]any{404, "deletion_not_found"}, [2]any{status, answer["code"]})
	require.NoError(t, c.service.Asking.Rows.Sweep(t.Context()))
	require.Empty(t, s.read(t, "SELECT id FROM vor_asked"))
	require.Len(t, s.tombstones(t), 1)
}
