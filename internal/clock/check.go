package clock

import (
	"context"
	"regexp"
	"slices"
	"sync"
	"time"
)

// The states of a clock.
const (
	// Synced: the middle one of the sources is within the limit.
	Synced = "synced"
	// Off: it is not.
	Off = "off"
	// Unknown: no source is set, or none answered.
	Unknown = "unknown"

	// MaxSources is how many sources are asked. More are left out.
	MaxSources = 4
)

// hostName is a full DNS name: two or more labels of letters, digits and hyphens.
var hostName = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?(\.[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?)+$`)

// IsHost tells whether a text is the full name of a host, in small letters, of at most 253 characters. A name of one
// label is none: the names of the sources stand in the ledger, and one word alone could be anything that somebody typed.
func IsHost(name string) bool { return len(name) <= 253 && hostName.MatchString(name) }

// Source is what one source said.
type Source struct {
	Name string
	// Offset is how far the clock of the source is before ours.
	Offset time.Duration
}

// Reading is what the sources said together.
type Reading struct {
	State string
	// Sources are the ones that answered, in the order of the setting.
	Sources []Source
	// Set is how many sources were asked.
	Set int
	// Offset is the middle one of the offsets, when a source answered.
	Offset time.Duration
}

// Checker asks the sources.
type Checker struct {
	// Sources gives the names, and MaxOffset how far the middle one may be off.
	Sources   func() []string
	MaxOffset func() time.Duration
	// Now is the clock that is measured. Dial may be nil.
	Now  func() time.Time
	Dial Dial
}

// names gives the sources that are asked: names of hosts, each once, at most MaxSources.
func (c *Checker) names() []string {
	var out []string
	for _, name := range c.Sources() {
		if IsHost(name) && !slices.Contains(out, name) && len(out) < MaxSources {
			out = append(out, name)
		}
	}
	return out
}

// Measure asks every source at once. It takes askFor at most, and never fails: a source that does not answer, or answers
// what is no time, is left out.
func (c *Checker) Measure(ctx context.Context) Reading {
	names := c.names()
	to := c.Dial
	if to == nil {
		to = dial
	}
	offsets := make([]*time.Duration, len(names))
	var all sync.WaitGroup
	for i, name := range names {
		all.Go(func() {
			if offset, err := ask(ctx, to, name, c.Now); err == nil {
				offsets[i] = &offset
			}
		})
	}
	all.Wait()
	out := Reading{State: Unknown, Set: len(names)}
	var sorted []time.Duration
	for i, offset := range offsets {
		if offset != nil {
			out.Sources = append(out.Sources, Source{Name: names[i], Offset: *offset})
			sorted = append(sorted, *offset)
		}
	}
	if len(sorted) == 0 {
		return out
	}
	slices.Sort(sorted)
	// Of an even number the lower of the two in the middle: no mean of two sources that disagree.
	out.Offset = sorted[(len(sorted)-1)/2]
	out.State = Off
	if out.Offset.Abs() <= c.MaxOffset() {
		out.State = Synced
	}
	return out
}
