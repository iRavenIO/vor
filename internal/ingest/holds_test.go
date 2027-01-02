package ingest

import (
	"strings"
	"testing"

	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/stretchr/testify/require"
)

// Each scope holds what it names and nothing else. Afterwards the same deletion goes through.
func TestHold_EachScope(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	is := w.sender()
	for _, scope := range []string{domain.HoldStream, domain.HoldSender, domain.HoldPerson, domain.HoldTenant} {
		t.Run(scope, func(t *testing.T) {
			run, _ := w.sent(2)
			other, _ := w.sent(2)
			asked := HoldAsked{Scope: scope, Reason: "a dispute"}
			switch scope {
			case domain.HoldStream:
				asked.Sender, asked.Stream = is.ID, run
			case domain.HoldSender:
				asked.Sender = is.ID
			case domain.HoldPerson:
				asked.Ref = is.Owner
			}
			hold, err := c.Hold(ctx, ben, asked)
			require.NoError(t, err)
			require.True(t, ids.Valid(hold.ID, "vh"), hold.ID)
			_, err = c.Delete(ctx, ben, is.ID, run, "a reason")
			require.Equal(t, "held", codeOf(err))
			require.Equal(t, hold.ID, detailsOf(t, err)["hold"])
			_, err = c.Delete(ctx, ben, is.ID, other, "a reason")
			if scope == domain.HoldStream {
				require.NoError(t, err, "a hold over another stream")
			} else {
				require.Equal(t, "held", codeOf(err))
			}

			released, err := c.Release(ctx, ben, hold.ID, "it is over")
			require.NoError(t, err)
			require.Greater(t, released.Block, hold.Block)
			_, err = c.Delete(ctx, ben, is.ID, run, "a reason")
			require.NoError(t, err)
			_, err = c.Release(ctx, ben, hold.ID, "it is over")
			require.Equal(t, "hold_not_found", codeOf(err))
		})
	}
	report := w.verified()
	require.Equal(t, 0, report.Exit(), report.Verdict())
}

// A refused act writes no entry and leaves no note.
func TestHold_Refused(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	run, _ := w.sent(2)
	is := w.sender()
	before := len(w.store.names(""))
	for name, of := range map[string]struct {
		asked HoldAsked
		code  string
	}{
		"no scope":                 {HoldAsked{Reason: "a"}, "invalid_request"},
		"an unknown scope":         {HoldAsked{Scope: "all", Reason: "a"}, "invalid_request"},
		"a stream without sender":  {HoldAsked{Scope: "stream", Stream: run, Reason: "a"}, "invalid_request"},
		"a sender with a stream":   {HoldAsked{Scope: "sender", Sender: is.ID, Stream: run, Reason: "a"}, "invalid_request"},
		"everything with a sender": {HoldAsked{Scope: "tenant", Sender: is.ID, Reason: "a"}, "invalid_request"},
		"a person without ref":     {HoldAsked{Scope: "person", Reason: "a"}, "invalid_request"},
		"a ref of another form":    {HoldAsked{Scope: "person", Ref: is.ID, Reason: "a"}, "invalid_request"},
		"no reason":                {HoldAsked{Scope: "tenant"}, "invalid_request"},
		"a sender nobody knows":    {HoldAsked{Scope: "sender", Sender: ids.New("snd"), Reason: "a"}, "sender_not_found"},
		"a stream nobody knows":    {HoldAsked{Scope: "stream", Sender: is.ID, Stream: w.d.NewRun(t), Reason: "a"}, "stream_not_found"},
		"a person nobody knows":    {HoldAsked{Scope: "person", Ref: ids.New("vp"), Reason: "a"}, "person_not_found"},
	} {
		_, err := c.Hold(ctx, ben, of.asked)
		require.Equal(t, of.code, codeOf(err), name)
	}
	_, err := c.Release(ctx, ben, ids.New("vh"), "a")
	require.Equal(t, "hold_not_found", codeOf(err))
	require.Equal(t, before, len(w.store.names("")), "neither a block nor a note")
}

// The events come with the blocks, each once while the tables keep up, and again under the same ids after the tables are lost.
func TestHold_Events(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	hold, err := c.Hold(ctx, ben, HoldAsked{Scope: domain.HoldTenant, Reason: "a dispute"})
	require.NoError(t, err)
	w.told.mu.Lock()
	w.told.down = true
	w.told.mu.Unlock()
	_, err = c.Release(ctx, ben, hold.ID, "it is over")
	require.NoError(t, err, "the act is in the ledger")
	require.Len(t, w.ruled.holds, 1, "the tables wait for the event")
	w.told.mu.Lock()
	w.told.down = false
	w.told.mu.Unlock()
	require.NoError(t, c.Rules.Keep(ctx))
	require.Empty(t, w.ruled.holds)
	require.Equal(t, []string{"odin.vor.hold.set", "odin.vor.hold.released"}, w.holdEvents())
	require.NoError(t, c.Rules.Keep(ctx))
	require.Len(t, w.holdEvents(), 2)
	require.NoError(t, w.ruled.Empty(ctx))
	require.NoError(t, c.Rules.Keep(ctx))
	require.Len(t, w.holdEvents(), 2, "the same ids")
}

func (w *waitingWorld) holdEvents() (out []string) {
	w.told.mu.Lock()
	defer w.told.mu.Unlock()
	for _, subject := range w.told.order {
		if strings.HasPrefix(subject, "odin.vor.hold.") {
			out = append(out, subject)
		}
	}
	return out
}
