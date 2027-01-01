package persons

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/ledger"
)

// Names tells the name of a person or a key as it is shown today. ErrNoName: there is none to ask for. Any other error:
// nobody answers now.
type Names interface {
	Name(ctx context.Context, p Person) (string, error)
}

// ErrNoName says that there is no such person or key, or that it has no name.
var ErrNoName = errors.New("persons: there is no name to ask for")

// askAgain is how long somebody without a name is not asked for again.
const askAgain = 24 * time.Hour

// who is a person or a key without the name.
type who struct{ id, kind string }

func (p Person) who() who { return who{p.ID, p.Kind} }

// same tells whether an opening is that of the person of an act. An act knows no name, so any name fits it.
func same(opened, asked Person) bool {
	if asked.Name == "" {
		return opened.who() == asked.who()
	}
	return opened == asked
}

// wait notes a reference whose newest opening has no name, for the pass of each minute. Somebody who was asked for and has
// no name does not wait again before a day is over.
func (s *Persons) wait(ref string, p Person) {
	if s.o.Names == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if at, ok := s.nameless[p.who()]; ok && s.o.Clock.Now().Sub(at) < askAgain {
		return
	}
	s.unnamed[ref] = Person{ID: p.ID, Kind: p.Kind}
}

func (s *Persons) waits(ref string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.unnamed, ref)
}

// ask gives the name of today, or none. No error of it comes back: an act does not wait for a name. It tells whether the
// name may still come, which is so when nobody answered.
func (s *Persons) ask(ctx context.Context, p Person) (name string, later bool) {
	if s.o.Names == nil {
		return "", false
	}
	name, err := s.o.Names.Name(ctx, p)
	named := Person{ID: p.ID, Kind: p.Kind, Name: name}
	switch {
	case err == nil && name != "" && named.check() == nil:
		return name, false
	case err == nil || errors.Is(err, ErrNoName):
		s.mu.Lock()
		s.nameless[p.who()] = s.o.Clock.Now()
		s.mu.Unlock()
		return "", false
	}
	return "", true
}

// fill gives a name to the references that wait for one: a new opening with the name, and its commitment in the ledger.
// The older opening and its commitment stay as they are. It stops when nobody answers, and goes on a minute later.
func (s *Persons) fill(ctx context.Context) error {
	s.mu.Lock()
	waiting := make(map[string]Person, len(s.unnamed))
	for ref, p := range s.unnamed {
		waiting[ref] = p
	}
	s.mu.Unlock()
	refs := make([]string, 0, len(waiting))
	for ref := range waiting {
		refs = append(refs, ref)
	}
	slices.Sort(refs)
	for _, ref := range refs {
		p := waiting[ref]
		// Somebody who was erased meanwhile is not asked for, and gets no opening.
		if _, erased, err := s.of(ctx, ref); err != nil {
			return err
		} else if erased {
			s.waits(ref)
			continue
		}
		name, later := s.ask(ctx, p)
		if later {
			return nil
		}
		if name == "" {
			s.waits(ref)
			continue
		}
		p.Name = name
		commit, ok, err := s.commitment(ctx, ref, p)
		if err != nil {
			return err
		}
		if ok && commit != "" {
			entry := record.ObjectValue(record.Field("kind", record.TextValue(ledger.KindPerson)),
				record.Field("ref", record.TextValue(ref)), record.Field("commit", record.TextValue(commit)))
			if _, err := s.o.Ledger.Append(ctx, entry); err != nil {
				return unavailable(err)
			}
		}
		s.waits(ref)
	}
	return nil
}
