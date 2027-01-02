//go:build integration

package app

import (
	"bytes"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/send"
)

// handed gives the events of a file of kept records, as a sender hands them in.
func handed(t *testing.T, file string) (out []send.Event) {
	t.Helper()
	all, err := os.ReadFile(file)
	require.NoError(t, err)
	for line := range bytes.Lines(all) {
		r, err := record.Read(bytes.TrimSpace(line))
		require.NoError(t, err)
		action, _ := r.Get("action").Text()
		outcome, _ := r.Get("outcome").Text()
		out = append(out, send.Event{Action: action, Outcome: outcome, Attrs: r.Get("attrs")})
	}
	return out
}

// sender is a service of its own that uses the package send, approved.
func (c *sendingCopy) sender(t *testing.T, owner, admin string) (s *send.Sender, id string) {
	t.Helper()
	s, err := send.Open(t.TempDir(), c.url, send.Token(owner), send.Options{Source: "test", Audience: c.issuer.Base, Problem: func(err error) { t.Log(err) }})
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	is, err := s.Enrol(t.Context(), "test", "service")
	require.NoError(t, err)
	status, answer := c.call(t, "POST", "/vor/v1/acts/senders/"+is.ID+"/approve", admin, nil)
	require.Equal(t, 200, status, answer)
	return s, is.ID
}

// A review, a mail, a try and a refusal go into one table. It is the same when the index is built again, and what came out of a
// deleted stream is gone.
func TestActs_OneTable(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	owner, _, admin := s.tokens(t)
	x := c.index(t)
	from, id := c.sender(t, owner, admin)
	events := handed(t, "../event/testdata/act-1.jsonl")
	more := events[0]
	more.Attrs = record.ObjectValue(append(more.Attrs.Members(), record.Field("body", record.TextValue("Dear Anna")))...)
	require.NoError(t, from.Append(append(events, more)...))
	wrong := events[0]
	wrong.Attrs = record.ObjectValue(record.Field("for", record.TextValue("Dear Anna")))
	require.ErrorIs(t, from.Append(wrong), record.ErrRefused)
	require.NoError(t, from.Flush(t.Context()))
	require.NoError(t, x.indexer.Sweep(t.Context()))

	rows, err := x.rows.Dump(t.Context(), "acts")
	require.NoError(t, err)
	require.Len(t, rows, 4)
	digest := "sha384:" + strings.Repeat("ab", 48)
	require.Contains(t, rows[0], "database billing invoices/4711 ")
	require.Contains(t, rows[0], " stranger 0 0 0 0 refused no-strangers 0 ")
	require.Contains(t, rows[1], " review.submit write "+digest+" usr_anna cli_goose run_01KE0000000000000000000001 reviewer "+digest+
		" outside 7 gra_1 reviews ['check','judges'] ['chk_1','jdg_1'] ['svc_norn','svc_kvasir'] member 1 2 5 0 sent  0 ")
	require.Contains(t, rows[2], " sent  1 ", "one member is not known")
	require.Contains(t, rows[3], "mail acc_1  ")
	require.Contains(t, rows[3], " 1 held  0 ")
	require.NotContains(t, strings.Join(rows, ""), "Dear")

	before := x.tables(t)
	require.NoError(t, x.indexer.Reindex(t.Context()))
	require.Equal(t, before, x.tables(t))

	stream := strings.Fields(rows[0])[5]
	status, answer := c.call(t, "POST", "/vor/v1/acts/senders/"+id+"/streams/"+stream+"/delete", s.issuer.Token(t, map[string]any{"role": "owner"}),
		map[string]any{"reason": "the end of the test"})
	require.Contains(t, []int{200, 202}, status, answer)
	require.NoError(t, x.indexer.Sweep(t.Context()))
	rows, err = x.rows.Dump(t.Context(), "acts")
	require.NoError(t, err)
	require.Empty(t, rows)
}
