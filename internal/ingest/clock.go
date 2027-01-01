package ingest

import (
	"context"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/logx"
	timecheck "github.com/iRavenIO/vor/internal/clock"
	"github.com/iRavenIO/vor/internal/ledger"
)

const (
	// ClockOffAlert is raised while the clock of this copy is further from the sources than the limit.
	ClockOffAlert = "vor.clock.off"
	// ClockUnknownAlert is raised after unknownAfter without an answer of any source, while sources are set.
	ClockUnknownAlert = "vor.clock.unknown"
	unknownAfter      = time.Hour
	// clockEvery is how often the sources are asked, and clockEntryEvery how often an entry is written when nothing changes.
	clockEvery      = time.Hour
	clockEntryEvery = 24 * time.Hour
)

// Measurer asks the sources of time. *clock.Checker of this repository is one.
type Measurer interface {
	Measure(ctx context.Context) timecheck.Reading
}

// ClockWatch writes what the clock of this copy is worth into the ledger: at its start, once a day and when the state
// changes. It holds no batch back: a ledger that stops loses records, and the entry says what the time was worth.
type ClockWatch struct {
	Sources Measurer
	Chain   Appender
	Alerts  ledger.Alerts
	Clock   clock.Clock

	// state is that of the newest entry, and entered its time. unknownSince is since when no source answered.
	state        string
	entered      time.Time
	unknownSince time.Time
	off, unknown bool
}

func clockEntry(r timecheck.Reading) record.Value {
	sources := make([]record.Value, 0, len(r.Sources))
	for _, s := range r.Sources {
		sources = append(sources, record.ObjectValue(text("name", s.Name), record.Field("offset_us", record.WholeValue(s.Offset.Microseconds()))))
	}
	return record.ObjectValue(text("kind", ledger.KindClock), text("state", r.State), record.Field("sources", record.ArrayValue(sources...)))
}

// alert raises or ends an alert when what it says changed. held is whether it is raised now.
func (w *ClockWatch) alert(ctx context.Context, key string, held *bool, on bool, data map[string]any) {
	if on == *held || w.Alerts == nil {
		return
	}
	var err error
	if on {
		err = w.Alerts.Raise(ctx, key, data)
	} else {
		err = w.Alerts.Clear(ctx, key)
	}
	if err != nil {
		logx.Event(ctx, "clock.alert_not_told")
		return
	}
	*held = on
}

// Look asks the sources once, writes an entry when one is due, and keeps the alerts as the state is.
func (w *ClockWatch) Look(ctx context.Context) {
	r := w.Sources.Measure(ctx)
	if ctx.Err() != nil {
		return
	}
	now := w.Clock.Now()
	if r.State != w.state || now.Sub(w.entered) >= clockEntryEvery {
		if _, err := w.Chain.Append(ctx, clockEntry(r)); err != nil {
			// The next look tries again: the state is not noted as entered.
			logx.Event(ctx, "clock.not_entered", logx.ErrorKind("ledger"))
		} else {
			w.state, w.entered = r.State, now
			logx.Event(ctx, "clock.entered")
		}
	}
	w.alert(ctx, ClockOffAlert, &w.off, r.State == timecheck.Off, map[string]any{"offset_ms": r.Offset.Milliseconds()})
	if r.State != timecheck.Unknown || r.Set == 0 {
		w.unknownSince = time.Time{}
	} else if w.unknownSince.IsZero() {
		w.unknownSince = now
	}
	w.alert(ctx, ClockUnknownAlert, &w.unknown, !w.unknownSince.IsZero() && now.Sub(w.unknownSince) >= unknownAfter, map[string]any{"sources": r.Set})
}

// Run looks at once, each hour and when kick says that the sources changed, until ctx ends.
func (w *ClockWatch) Run(ctx context.Context, kick <-chan struct{}) {
	tick := time.NewTicker(clockEvery)
	defer tick.Stop()
	for {
		w.Look(ctx)
		select {
		case <-ctx.Done():
			return
		case <-kick:
		case <-tick.C:
		}
	}
}
