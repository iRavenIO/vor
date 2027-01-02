package index

import (
	"context"
	"time"

	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/internal/domain"
)

const (
	// UnstartedAlert stands while there is an end of a run that nobody started.
	UnstartedAlert = "vor.run.unstarted"
	// OutsideAlert stands while there is an act that is not in the list of tools of its run.
	OutsideAlert = "vor.run.outside_tools"

	// A start and an end come from two senders, each at its own time. So an event is compared when it is this old, and for so long.
	compareAfter = 10 * time.Minute
	compareFor   = 30 * 24 * time.Hour
	mostFindings = 1000
)

var compared = []struct{ kind, alert string }{{domain.Unstarted, UnstartedAlert}, {domain.Outside, OutsideAlert}}

// compare looks for the events of runs that do not fit together, at most once a minute. A new finding raises its alert, and the
// alert ends when nothing is found any more.
func (x *Indexer) compare(ctx context.Context) {
	now := x.o.Clock.Now()
	if now.Sub(x.looked) < sweepEvery {
		return
	}
	if x.found == nil {
		x.found = map[string][]domain.Finding{}
	}
	for _, c := range compared {
		found, err := x.o.Rows.Findings(ctx, c.kind, now.Add(-compareFor), now.Add(-compareAfter), mostFindings)
		if err != nil {
			logx.Event(ctx, "index.not_compared", logx.ErrorKind("index"))
			return
		}
		if x.o.Alerts == nil {
			x.found[c.kind] = found
			continue
		}
		if len(found) == 0 && len(x.found[c.kind]) > 0 {
			err = x.o.Alerts.Clear(ctx, c.alert)
		}
		if one, ok := fresh(found, x.found[c.kind]); ok {
			data := map[string]any{"run": one.Run, "count": len(found)}
			if one.Part > 0 {
				data["part"] = one.Part
			}
			if one.Action != "" {
				data["action"] = one.Action
			}
			err = x.o.Alerts.Raise(ctx, c.alert, data)
		}
		if err != nil {
			logx.Event(ctx, "index.alert_not_told")
			return
		}
		x.found[c.kind] = found
	}
	x.looked = now
}

// fresh gives the first finding that was not there before.
func fresh(found, before []domain.Finding) (domain.Finding, bool) {
	had := map[domain.Finding]bool{}
	for _, f := range before {
		had[f] = true
	}
	for _, f := range found {
		if !had[f] {
			return f, true
		}
	}
	return domain.Finding{}, false
}

// Found is how many findings of a kind stood when the events of runs were compared last. It counts to a thousand.
func (x *Indexer) Found(kind string) float64 {
	x.mu.Lock()
	defer x.mu.Unlock()
	return float64(len(x.found[kind]))
}
