//go:build integration

package app

import (
	"bytes"
	"context"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/vor/internal/check"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/segment"
	"github.com/iRavenIO/vor/internal/store"
)

// checkNotes keeps the commands that a check sends.
type checkNotes struct{ sent []domain.CheckNote }

func (n *checkNotes) PublishAs(_ context.Context, _, _ string, _ queue.Actor, data any) error {
	n.sent = append(n.sent, data.(domain.CheckNote))
	return nil
}

// failed keeps what the newest alert named.
type failed struct{ objects []string }

func (f *failed) Raise(_ context.Context, _ string, data map[string]any) error {
	f.objects, _ = data["objects"].([]string)
	return nil
}
func (f *failed) Clear(context.Context, string) error { f.objects = nil; return nil }

// On the real store a clean check is one entry with no fault. A changed and a removed segment are each named.
func TestCheck_TheStoreIsChecked(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	owner, _, admin := s.tokens(t)
	d := c.device(t, owner, admin, deviceOne, 1)
	run := d.NewRun(t)
	d.Add(t, run, 3)
	require.EqualValues(t, 5, d.Seal(t, run))
	d.Add(t, run, 2)
	require.EqualValues(t, 8, d.Seal(t, run))
	for _, stretch := range [][2]int64{{1, 5}, {6, 8}} {
		status, answer, _ := c.post(t, owner, d.Batch(t, run, stretch[0], stretch[1]))
		require.Equal(t, 200, status, answer)
	}
	clk, notes, alerts := testkit.Clock(time.Now()), &checkNotes{}, &failed{}
	checker := &check.Checker{Chain: c.reader, Segments: segment.New(segment.Options{Sealed: c.objects, Working: c.objects, Sealer: s.inside(t).sealer, Clock: clock.System{}, Tenant: s.stack.Tenant}),
		Entered: &store.Settings{DB: c.db, Tenant: c.stack.Tenant, Clock: clock.System{}},
		Alerts:  alerts, Commands: notes, Lock: c.stack.Cache(), Clock: clk, Tenant: c.stack.Tenant, Hours: func() int64 { return 24 }}
	chronicle := newChronicle(c.settings, "0.7.0", formsHash)
	into := audits{chronicle: chronicle, entry: c.service.Rules.Checked, follow: c.ledger.Follow, add: c.ledger.Append, newest: c.settings.newest}
	look := func() domain.CheckNote {
		t.Helper()
		before := len(notes.sent)
		checker.Look(t.Context())
		require.Len(t, notes.sent, before+1)
		note := notes.sent[before]
		require.NoError(t, into.note(t.Context(), note))
		require.NoError(t, into.note(t.Context(), note))
		require.NoError(t, chronicle.write(t.Context(), c.ledger.Follow, c.ledger.Append))
		return note
	}
	require.Zero(t, look().Faults)
	entries := s.linesOf(t, ledger.KindChecked)
	require.Len(t, entries, 1)
	require.Contains(t, entries[0], `"faults":0`)
	clk.Add(time.Hour)
	checker.Look(t.Context())
	require.Len(t, notes.sent, 1, "no check is due")

	var objects []string
	require.NoError(t, s.reader.Blocks(t.Context(), 0, func(b *ledger.Block) error {
		for _, e := range b.Entries {
			if name, _ := e.Value.Get("object").Text(); e.Kind == ledger.KindSegment {
				objects = append(objects, name)
			}
		}
		return nil
	}))
	require.Len(t, objects, 2)
	body, err := c.objects.Get(t.Context(), objects[0])
	require.NoError(t, err)
	whole, err := io.ReadAll(body)
	require.NoError(t, err)
	require.NoError(t, body.Close())
	changed := bytes.Clone(whole)
	changed[len(changed)/2] ^= 1
	put := func(data []byte) {
		t.Helper()
		require.NoError(t, c.objects.Delete(t.Context(), objects[0]))
		wrote, err := c.objects.PutIfAbsent(t.Context(), objects[0], bytes.NewReader(data), int64(len(data)))
		require.NoError(t, err)
		require.True(t, wrote)
	}
	put(changed)
	clk.Add(24 * time.Hour)
	require.EqualValues(t, 1, look().Faults)
	require.Equal(t, objects[:1], alerts.objects)

	put(whole)
	require.NoError(t, c.objects.Delete(t.Context(), objects[1]))
	clk.Add(24 * time.Hour)
	require.EqualValues(t, 1, look().Faults)
	require.Equal(t, objects[1:], alerts.objects)
	require.Len(t, s.linesOf(t, ledger.KindChecked), 3)
	require.Equal(t, []string{alertOf(check.FailedAlert, "raised")}, s.linesOf(t, ledger.KindAlert))
}
