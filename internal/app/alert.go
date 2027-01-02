package app

import (
	"context"

	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/vor/internal/ledger"
)

// Alerts tells Odin that something needs a person, and that it no longer does. Odin mails it and shows it.
type Alerts struct {
	Queue queue.Publisher
	// Told notes each turn of an alert for the ledger. Nil: the ledger is not told.
	Told func(key, state string)
}

// Raise tells of an alert. data holds ids and numbers, never a label or a reason.
func (a Alerts) Raise(ctx context.Context, key string, data map[string]any) error {
	return a.send(ctx, ledger.AlertRaised, key, data)
}

// Clear ends an alert.
func (a Alerts) Clear(ctx context.Context, key string) error {
	return a.send(ctx, ledger.AlertCleared, key, nil)
}

func (a Alerts) send(ctx context.Context, what, key string, data map[string]any) error {
	logx.Event(ctx, "alert."+logx.Word(what))
	if a.Told != nil {
		a.Told(key, what)
	}
	if data == nil {
		data = map[string]any{}
	}
	return a.Queue.Publish(ctx, "odin.vor.alert."+what, queue.Actor{},
		map[string]any{"key": key, "severity": "warning", "data": data})
}

// alerts gives what tells of the alerts of this program. In ingest the ledger says them too.
func (p *program) alerts() Alerts {
	out := Alerts{Queue: p.queue}
	if p.chronicle != nil {
		out.Told = p.chronicle.told
	}
	return out
}
