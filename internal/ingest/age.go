package ingest

import (
	"context"
	"errors"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/note"
	"github.com/iRavenIO/vor/internal/segment"
)

const (
	// ageEvery is how often the records that are too old are looked for, and ageAgain how soon after a fault.
	ageEvery = 24 * time.Hour
	ageAgain = time.Hour
	// lateBatch is how long after its month a data key may still get a segment: that of a batch that came at the last moment.
	lateBatch = time.Hour
)

// month is what the segments under one data key say. Months whose segments lie between each other are taken as one.
type month struct {
	// last is the last record under the key, and over when no new segment can come under it.
	last int64
	over time.Time
	// newest is the time of the newest segment of each class.
	newest map[string]int64
}

// aging is a stream as its end by age needs it: its months, oldest first, and the last record that ended.
type aging struct {
	id     streamID
	keys   map[string]int
	months []month
	ended  int64
}

func (a *aging) take(e ledger.Entry, at int64) {
	_, s := stretchOf(e)
	if !s.ok {
		return
	}
	if e.Kind == ledger.KindTombstone {
		a.ended = max(a.ended, s.last)
		return
	}
	text := func(name string) string { t, _ := e.Value.Get(name).Text(); return t }
	key, class := text("key"), text("class")
	if class == "" {
		class = domain.DefaultClass
	}
	i, there := a.keys[key]
	if !there {
		i = len(a.months)
		a.keys[key] = i
		m := month{newest: map[string]int64{}}
		if begin, err := time.Parse("200601", strings.TrimSuffix(path.Base(key), ".key")); err == nil {
			m.over = begin.AddDate(0, 1, 0).Add(lateBatch)
		}
		a.months = append(a.months, m)
	}
	for _, later := range a.months[i+1:] {
		for name, at := range later.newest {
			a.months[i].newest[name] = max(a.months[i].newest[name], at)
		}
		if later.over.IsZero() || a.months[i].over.IsZero() {
			a.months[i].over = time.Time{}
		} else if later.over.After(a.months[i].over) {
			a.months[i].over = later.over
		}
	}
	a.months = a.months[:i+1]
	for name, at := range a.keys {
		a.keys[name] = min(at, i)
	}
	a.months[i].last = s.last
	a.months[i].newest[class] = max(a.months[i].newest[class], at)
}

// through gives the last record that is too old, or 0 when there is none that did not end yet. A month ends when it is
// over and each of its segments is older than the class of it keeps one. The first month that stays keeps the later ones.
// over is when the last of these months was over.
func (a *aging) through(now rules, at time.Time) (out int64, over time.Time) {
	for _, m := range a.months {
		if m.over.IsZero() || at.Before(m.over) {
			break
		}
		for class, newest := range m.newest {
			days := now.class(class, at.UnixMicro()).MaxDays
			if days == 0 || at.UnixMicro() < newest+days*day.Microseconds() {
				return out, over
			}
		}
		if m.last > a.ended {
			out, over = m.last, m.over
		}
	}
	return out, over
}

// Age ends the records that are older than their class keeps them. It is safe to call from several copies: each tombstone is
// written once. What a hold or a floor covers stays until the next time.
func (s *Service) Age(ctx context.Context) error {
	now, err := s.rules(ctx)
	if err != nil {
		return err
	}
	at, ends := s.Clock.Now(), false
	for name := range now.classes {
		ends = ends || now.class(name, at.UnixMicro()).MaxDays > 0
	}
	if !ends {
		return nil
	}
	streams := map[streamID]*aging{}
	err = s.Registry.heads.chain.Blocks(ctx, 0, func(b *ledger.Block) error {
		for _, e := range b.Entries {
			id := stretchID(e)
			if id.stream == "" || (e.Kind != ledger.KindSegment && e.Kind != ledger.KindTombstone) {
				continue
			}
			if streams[id] == nil {
				streams[id] = &aging{id: id, keys: map[string]int{}}
			}
			streams[id].take(e, b.At)
		}
		return nil
	})
	if err != nil {
		return err
	}
	var first error
	for _, a := range streams {
		if through, over := a.through(now, at); through > 0 {
			if err := s.endOld(ctx, now, a.id, through, over); err != nil && first == nil {
				first = err
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return first
}

// endOld writes the tombstone of the records 1 to through of a stream, in the name of nobody.
func (s *Service) endOld(ctx context.Context, now rules, id streamID, through int64, over time.Time) error {
	senders, err := s.Registry.view()
	if err != nil {
		return err
	}
	is, ok := senders.device(id.device)
	if !ok {
		return nil
	}
	for _, h := range now.holds {
		if h.Covers(id.device, id.stream, is.Owner) {
			return nil
		}
	}
	// A record that waits for its seal lies under the key of the month in which it came, and it has no other. It waits for
	// waitFor at most, so the end comes soon after.
	waiting, err := s.Segments.Waiting(ctx, id.device)
	if err != nil {
		return unavailable(err)
	}
	if slices.ContainsFunc(waiting[id.stream], func(w segment.Waited) bool { return w.Modified.Before(over) }) {
		return nil
	}
	_, err = s.tombstone(ctx, caller{system: true}, is.ID, id.stream, through, domain.CauseRetention,
		func([]string) (note.Note, error) { return note.Note{}, nil }, func() {})
	if slices.ContainsFunc([]string{"held", "retained"}, func(code string) bool { return errs.Is(err, code) }) {
		return nil
	}
	if err == nil {
		logx.Event(ctx, "deletions.by_age")
	}
	return err
}

// RunAge ends what is too old at once and then each day, until ctx ends.
func (s *Service) RunAge(ctx context.Context) {
	for {
		wait := ageEvery
		if err := s.Age(ctx); err != nil && ctx.Err() == nil {
			logx.Event(ctx, "deletions.not_aged")
			wait = ageAgain
			if errors.Is(err, errNotReady) || errs.Is(err, "state_unknown") {
				wait = removeEvery
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}
