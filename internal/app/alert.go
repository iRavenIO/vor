package app

import (
	"context"

	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
)

// Alerts tells Odin that something needs a person, and that it no longer does. Odin mails it and shows it.
type Alerts struct{ Queue queue.Publisher }

// Raise tells of an alert. data holds ids and numbers, never a label or a reason.
func (a Alerts) Raise(ctx context.Context, key string, data map[string]any) error {
	return a.send(ctx, "raised", key, data)
}

// Clear ends an alert.
func (a Alerts) Clear(ctx context.Context, key string) error {
	return a.send(ctx, "cleared", key, nil)
}

func (a Alerts) send(ctx context.Context, what, key string, data map[string]any) error {
	logx.Event(ctx, "alert."+logx.Word(what))
	if data == nil {
		data = map[string]any{}
	}
	return a.Queue.Publish(ctx, "odin.vor.alert."+what, queue.Actor{},
		map[string]any{"key": key, "severity": "warning", "data": data})
}
