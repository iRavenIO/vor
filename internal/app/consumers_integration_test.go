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
)

// The program reads what is for it from the real queue: the command to index a block and that to enter an export.
func TestConsumers_ReadTheirCommands(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	p := s.inside(t)
	p.queue = s.stack.Queue()
	ctx, cancel := context.WithCancel(t.Context())
	var running sync.WaitGroup
	t.Cleanup(func() { cancel(); running.Wait() })
	kick, notes := make(chan struct{}, 1), make(chan string, 1)
	running.Go(func() { p.consumeIndex(ctx, kick) })
	running.Go(func() {
		p.consumeNotes(ctx, func(_ context.Context, n domain.ExportNote) error { notes <- n.ID; return nil })
	})
	q := s.stack.Queue()
	require.NoError(t, q.PublishAs(ctx, index.Command, ids.New("evt"), queue.Actor{}, map[string]int64{"v": index.CommandForm, "n": 1}))
	require.NoError(t, q.PublishAs(ctx, domain.NoteCommand, ids.New("evt"), queue.Actor{}, domain.ExportNote{ID: "one"}))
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
}
