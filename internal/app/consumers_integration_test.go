//go:build integration

package app

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/index"
	ingestion "github.com/iRavenIO/vor/internal/ingest"
)

// The program reads what is for it from the real queue: the command to index a block, that to enter an export, and the event
// of a deleted user.
func TestConsumers_ReadTheirCommands(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	p := s.inside(t)
	p.queue = s.stack.Queue()
	ctx, cancel := context.WithCancel(t.Context())
	var running sync.WaitGroup
	t.Cleanup(func() { cancel(); running.Wait() })
	checks := make(chan int64, 1)
	kick, notes, reads, users := make(chan struct{}, 1), make(chan string, 1), make(chan string, 1), make(chan string, 1)
	running.Go(func() { p.consumeIndex(ctx, kick) })
	running.Go(func() {
		p.consumeNotes(ctx, func(_ context.Context, n domain.ExportNote) error { notes <- n.ID; return nil },
			func(_ context.Context, n domain.AccessNote) { reads <- n.ID },
			func(_ context.Context, n domain.CheckNote) error { checks <- n.Through; return nil })
	})
	running.Go(func() {
		p.consumeUsers(ctx, func(_ context.Context, m queue.Message) error { users <- string(m.Data); return nil })
	})
	q := s.stack.Queue()
	require.NoError(t, q.PublishAs(ctx, index.Command, ids.New("evt"), queue.Actor{}, map[string]int64{"v": index.CommandForm, "n": 1}))
	require.NoError(t, q.PublishAs(ctx, domain.NoteCommand, ids.New("evt"), queue.Actor{}, domain.ExportNote{ID: "one"}))
	require.NoError(t, q.PublishAs(ctx, domain.NoteCommand, ids.New("evt"), queue.Actor{}, domain.AccessNote{ID: "two", What: domain.AccessContent}))
	require.NoError(t, q.PublishAs(ctx, domain.NoteCommand, ids.New("evt"), queue.Actor{}, domain.CheckNote{What: domain.NoteChecked, Through: 7}))
	require.NoError(t, q.PublishAs(ctx, ingestion.UserDeleted, ids.New("evt"), queue.Actor{}, map[string]string{"user": "usr_one"}))
	select {
	case <-kick:
	case <-time.After(time.Minute):
		t.Fatal("the command to index was not read")
	}
	select {
	case id := <-notes:
		require.Equal(t, "one", id)
	case <-time.After(time.Minute):
		t.Fatal("the command of an export was not read")
	}
	select {
	case id := <-reads:
		require.Equal(t, "two", id)
	case <-time.After(time.Minute):
		t.Fatal("the command of a read was not read")
	}
	select {
	case through := <-checks:
		require.EqualValues(t, 7, through)
	case <-time.After(time.Minute):
		t.Fatal("the command of a check was not read")
	}
	select {
	case data := <-users:
		require.JSONEq(t, `{"user":"usr_one"}`, data)
	case <-time.After(time.Minute):
		t.Fatal("the event of a deleted user was not read")
	}
}
