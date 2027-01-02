//go:build integration

package app

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/ledger"
)

// linesOf gives the entries of one kind, in order.
func (s *sending) linesOf(t *testing.T, kind string) (out []string) {
	t.Helper()
	require.NoError(t, s.reader.Blocks(t.Context(), 0, func(b *ledger.Block) error {
		for _, e := range b.Entries {
			if e.Kind == kind {
				out = append(out, string(e.Line))
			}
		}
		return nil
	}))
	return out
}

// On the real ledger two copies of a version write one entry, and an alert that both see rises and ends once. A copy that
// starts later knows it from the rows.
func TestChronicle_OnTheRealLedger(t *testing.T) {
	s := prepare(t).sending(t)
	one, two := s.copy(t), s.copy(t)
	of := func(c *sendingCopy, version string) *chronicle { return newChronicle(c.settings, version, formsHash) }
	write := func(c *sendingCopy, says *chronicle) {
		t.Helper()
		require.NoError(t, says.write(t.Context(), c.ledger.Follow, c.ledger.Append))
	}
	first, second := of(one, "0.7.0"), of(two, "0.7.0")
	both := func(state string) {
		t.Helper()
		first.told("vor.clock.off", state)
		second.told("vor.clock.off", state)
		var all sync.WaitGroup
		errs := make(chan error, 2)
		all.Go(func() { errs <- first.write(context.Background(), one.ledger.Follow, one.ledger.Append) })
		all.Go(func() { errs <- second.write(context.Background(), two.ledger.Follow, two.ledger.Append) })
		all.Wait()
		require.NoError(t, <-errs)
		require.NoError(t, <-errs)
	}
	both(ledger.AlertRaised)
	both(ledger.AlertRaised)
	both(ledger.AlertCleared)
	require.Equal(t, []string{writerOf("0.7.0")}, s.linesOf(t, ledger.KindWriter))
	require.Equal(t, []string{alertOf("vor.clock.off", "raised"), alertOf("vor.clock.off", "cleared")}, s.linesOf(t, ledger.KindAlert))

	one.stop()
	two.stop()
	three := s.copy(t)
	write(three, of(three, "0.7.0"))
	write(three, of(three, "0.8.0"))
	require.Equal(t, []string{writerOf("0.7.0"), writerOf("0.8.0")}, s.linesOf(t, ledger.KindWriter))

	admin, reader := s.issuer.Token(t, map[string]any{"role": "admin", "sub": ids.New("usr")}), s.issuer.Token(t, map[string]any{"role": "reader"})
	path := "/vor/v1/acts/alerts/vor.clock.off/note"
	status, answer := three.call(t, "POST", path, reader, map[string]any{"text": "the time server was moved"})
	require.Equal(t, [2]any{403, "forbidden"}, [2]any{status, answer["code"]})
	status, answer = three.call(t, "POST", path, admin, map[string]any{"text": "the time server was moved"})
	require.Equal(t, 200, status, answer)
	alerts := s.linesOf(t, ledger.KindAlert)
	require.Len(t, alerts, 3)
	require.Contains(t, alerts[2], `"note":"vnt_`)
}
