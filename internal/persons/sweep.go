package persons

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

const (
	// DifferAlert is raised while an opening does not match its commitment.
	DifferAlert = "vor.persons.differ"
	// MissingAlert is raised while an opening is gone and its reference has no tombstone.
	MissingAlert = "vor.persons.missing"

	sweepEvery = time.Minute
	// lookAt is how many openings a sweep reads. The sweeps go round.
	lookAt = 100
	// named is how many references an alert names.
	named = 20
	// scanBlocks is how many blocks a sweep reads to find out whether the ledger has the commitment of an old opening.
	scanBlocks = 1000
)

var errEnough = errors.New("enough blocks for this sweep")

// watch is what the sweeps know.
type watch struct {
	// next is the reference that the next sweep reads first. round is true once every opening was read since the start.
	next  string
	round bool
	// differ are the references with an opening that does not match.
	differ map[string]bool
	// told is true for an alert whose end was not told yet, also once after a start: the copy that raised it may be gone.
	told map[string]bool
	// old are the openings that no row commits to, while the ledger is read for them, and read is the last block that was.
	old  []object
	read int64
}

// Run sweeps at once and each minute until ctx ends.
func (s *Persons) Run(ctx context.Context) {
	tick := time.NewTicker(sweepEvery)
	defer tick.Stop()
	for {
		if err := s.Sweep(ctx); err != nil && ctx.Err() == nil {
			logx.Event(ctx, "persons.not_swept")
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// Sweep destroys again what a tombstone ended, removes the openings that never came into the ledger, and looks whether the
// others are there and match.
func (s *Persons) Sweep(ctx context.Context) error {
	applyErr := s.apply(ctx)
	commitments, err := s.o.Rows.Commitments(ctx)
	if err != nil {
		return unavailable(err)
	}
	// The openings are listed after the commitments: an opening is there before its commitment is.
	all, err := s.list(ctx, "")
	if err != nil {
		return err
	}
	// This needs no more of the ledger than the block of each tombstone.
	erased, err := s.eraseAgain(ctx, all)
	if err := errors.Join(applyErr, err); err != nil {
		return err
	}
	known, there := map[string][]domain.Commitment{}, map[string][]object{}
	for _, c := range commitments {
		if _, gone := erased[c.Ref]; !gone {
			known[c.Ref] = append(known[c.Ref], c)
		}
	}
	for _, o := range all {
		if _, gone := erased[o.ref]; !gone {
			there[o.ref] = append(there[o.ref], o)
		}
	}
	if err := s.unused(ctx, known, there); err != nil {
		return err
	}
	if err := s.tieAgain(ctx, true); err != nil {
		return err
	}
	missing, err := s.missing(ctx, known, there)
	if err != nil {
		return err
	}
	s.tell(ctx, MissingAlert, missing, true)
	return errors.Join(s.look(ctx, known, there), s.fill(ctx))
}

// eraseAgain removes the openings of every reference that has a tombstone, and what finds its person. It gives the
// references whose tombstone was read in the ledger.
func (s *Persons) eraseAgain(ctx context.Context, all []object) (map[string]int64, error) {
	erased, err := s.o.Rows.Erased(ctx)
	if err != nil {
		return nil, unavailable(err)
	}
	tied, err := s.o.Rows.Tied(ctx)
	if err != nil {
		return nil, unavailable(err)
	}
	remaining, err := s.o.Rows.Remaining(ctx)
	if err != nil {
		return nil, unavailable(err)
	}
	openings := map[string][]object{}
	for _, o := range all {
		openings[o.ref] = append(openings[o.ref], o)
	}
	var faults []error
	gone := 0
	for ref, block := range erased {
		yes, err := s.confirmed(ctx, ref, block)
		if err != nil {
			faults = append(faults, err)
		}
		if !yes {
			delete(erased, ref)
			continue
		}
		if _, ok := tied[ref]; ok {
			if err := s.o.Rows.Untie(ctx, ref); err != nil {
				faults = append(faults, unavailable(err))
			}
		}
		if err := s.remove(ctx, openings[ref]); err != nil {
			faults = append(faults, err)
			continue
		}
		gone += len(openings[ref])
		if _, yes := remaining[ref]; yes || len(openings[ref]) > 0 {
			if err := s.o.Rows.Removed(ctx, ref, s.o.Clock.Now()); err != nil {
				faults = append(faults, unavailable(err))
			}
		}
	}
	if gone > 0 {
		logx.Event(ctx, "persons.erased_again", logx.Count(gone))
	}
	return erased, errors.Join(faults...)
}

// unused removes the openings whose commitment never came into the ledger. Their act failed. The table does not decide
// that: the whole ledger is read for them first, some blocks at each sweep, and a row that was lost is written again.
func (s *Persons) unused(ctx context.Context, known map[string][]domain.Commitment, there map[string][]object) error {
	s.mu.Lock()
	old, read := s.state.old, s.state.read
	s.mu.Unlock()
	if len(old) == 0 {
		now := s.o.Clock.Now()
		read = 0
		for ref, objects := range there {
			for _, o := range objects {
				if now.Sub(o.modified) > sweepAfter && !inLedger(known[ref], o) {
					old = append(old, o)
				}
			}
		}
		if len(old) == 0 {
			return nil
		}
	}
	var lost []domain.Commitment
	last := read
	err := s.o.Chain.Blocks(ctx, read, func(b *ledger.Block) error {
		if b.N-read > scanBlocks {
			return errEnough
		}
		commitments, _ := said(b)
		for _, c := range commitments {
			o := func(o object) bool { return o.ref == c.Ref && o.part == partOf(c.Commit) }
			if slices.ContainsFunc(old, o) {
				lost = append(lost, c)
			}
		}
		last = b.N
		return nil
	})
	if err != nil && !errors.Is(err, errEnough) {
		return err
	}
	if len(lost) > 0 {
		logx.Event(ctx, "persons.rows_were_lost", logx.Count(len(lost)))
		if err := s.o.Rows.Add(ctx, lost); err != nil {
			return unavailable(err)
		}
		old = slices.DeleteFunc(old, func(o object) bool {
			return slices.ContainsFunc(lost, func(c domain.Commitment) bool { return o.ref == c.Ref && o.part == partOf(c.Commit) })
		})
	}
	if err == nil {
		if err := s.remove(ctx, old); err != nil {
			return err
		}
		if len(old) > 0 {
			logx.Event(ctx, "persons.unused_removed", logx.Count(len(old)))
		}
		old = nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state.old, s.state.read = old, last
	return nil
}

// missing gives the references that a commitment names and that have no object for it.
func (s *Persons) missing(ctx context.Context, known map[string][]domain.Commitment, there map[string][]object) ([]string, error) {
	var out []string
	for ref, commitments := range known {
		if slices.ContainsFunc(commitments, func(c domain.Commitment) bool { _, ok := matching(there[ref], c.Commit); return !ok }) {
			out = append(out, ref)
		}
	}
	if len(out) == 0 {
		return nil, nil
	}
	// One may have been erased between the two looks.
	erased, err := s.o.Rows.Erased(ctx)
	if err != nil {
		return nil, unavailable(err)
	}
	out = slices.DeleteFunc(out, func(ref string) bool { _, gone := erased[ref]; return gone })
	slices.Sort(out)
	return out, nil
}

// look reads the openings of some references, and of each that did not match before.
func (s *Persons) look(ctx context.Context, known map[string][]domain.Commitment, there map[string][]object) error {
	refs := make([]string, 0, len(known))
	for ref := range known {
		refs = append(refs, ref)
	}
	slices.Sort(refs)
	s.mu.Lock()
	next := s.state.next
	bad := s.state.differ
	s.state.differ = map[string]bool{}
	s.mu.Unlock()
	// Until each of them was read again, they stay.
	unread := bad
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		for ref := range unread {
			if _, ok := known[ref]; ok {
				s.state.differ[ref] = true
			}
		}
	}()
	begin, _ := slices.BinarySearch(refs, next)
	count, end := 0, begin
	for end < len(refs) && count < lookAt {
		count += len(known[refs[end]])
		end++
	}
	turn := slices.Clone(refs[begin:end])
	for ref := range bad {
		if _, ok := known[ref]; ok && !slices.Contains(turn, ref) {
			turn = append(turn, ref)
		}
	}
	for _, ref := range turn {
		differs, err := s.compare(ctx, known[ref], there[ref])
		if err != nil {
			return err
		}
		delete(unread, ref)
		if differs {
			s.mu.Lock()
			s.state.differ[ref] = true
			s.mu.Unlock()
		}
	}
	s.mu.Lock()
	if end < len(refs) {
		s.state.next = refs[end]
	} else {
		s.state.next, s.state.round = "", true
	}
	round := s.state.round
	var found []string
	for ref := range s.state.differ {
		found = append(found, ref)
	}
	s.mu.Unlock()
	slices.Sort(found)
	s.tell(ctx, DifferAlert, found, round)
	return nil
}

func (s *Persons) compare(ctx context.Context, commitments []domain.Commitment, there []object) (bool, error) {
	for i, c := range commitments {
		o, ok := matching(there, c.Commit)
		if !ok {
			continue
		}
		who, is, err := s.open(ctx, o)
		if errors.Is(err, ErrNotOpened) {
			continue
		}
		if errors.Is(err, ErrDiffers) || (err == nil && is != c.Commit) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		// The newest opening without a name waits for one, also after a start.
		if i == len(commitments)-1 && who.Name == "" {
			s.wait(c.Ref, who)
		}
	}
	return false, nil
}

// differs notes a reference whose opening does not match, and tells it at once.
func (s *Persons) differs(ctx context.Context, ref string) {
	s.mu.Lock()
	s.state.differ[ref] = true
	s.mu.Unlock()
	s.tell(ctx, DifferAlert, []string{ref}, false)
}

// tell raises an alert with the references, again at each sweep while there are any, and ends it when all was read and
// there are none.
func (s *Persons) tell(ctx context.Context, alert string, refs []string, whole bool) {
	s.mu.Lock()
	told := s.state.told[alert]
	s.mu.Unlock()
	var err error
	switch {
	case len(refs) > 0:
		told = true
		err = s.o.Alerts.Raise(ctx, alert, map[string]any{"count": len(refs), "refs": refs[:min(named, len(refs))]})
	case whole && told:
		if err = s.o.Alerts.Clear(ctx, alert); err == nil {
			told = false
		}
	}
	if err != nil {
		logx.Event(ctx, "persons.alert_not_told")
	}
	s.mu.Lock()
	s.state.told[alert] = told
	s.mu.Unlock()
}
