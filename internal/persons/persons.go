package persons

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha512"
	"encoding/hex"
	"errors"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

const (
	// kindTombstone is the entry that ends what it names. One with a reference ends a person.
	kindTombstone = "tombstone"

	// freshFor is how long an opening that is not in the ledger yet may still be used, and appendFor how long an act may
	// take after that. Both are far below sweepAfter, when such an opening is removed: nobody can be using it then.
	freshFor   = time.Hour
	appendFor  = 10 * time.Minute
	sweepAfter = 24 * time.Hour

	// applyBlocks is how many blocks are applied at a time.
	applyBlocks = 100
	// tries is how often something is done again that another copy came in between.
	tries = 5
)

var (
	errEnds  = errors.New("every reference ended while it was used")
	errMoved = errors.New("the tables stand at another block")
)

// Objects is the working area of the object store. *blob.Store is one.
type Objects interface {
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	List(ctx context.Context, prefix, after string) ([]blob.Object, error)
	PutIfAbsent(ctx context.Context, key string, r io.Reader, size int64) (bool, error)
	Delete(ctx context.Context, key string) error
}

// Sealer seals and opens the openings. *sealer.Sealer is one.
type Sealer interface {
	Seal(ctx context.Context, key string, plain []byte, aad string) (string, error)
	Open(ctx context.Context, key, sealed, aad string) ([]byte, error)
}

// Rows are the tables. *store.Persons is one.
type Rows interface {
	Applied(ctx context.Context) (int64, error)
	Apply(ctx context.Context, from, n int64, commitments []domain.Commitment, erased []domain.Erased) (bool, error)
	Add(ctx context.Context, commitments []domain.Commitment) error
	Commitments(ctx context.Context) ([]domain.Commitment, error)
	Of(ctx context.Context, ref string) ([]domain.Commitment, int64, error)
	Erased(ctx context.Context) (map[string]int64, error)
	Tied(ctx context.Context) (map[string]int64, error)
	Remaining(ctx context.Context) (map[string]int64, error)
	Removed(ctx context.Context, ref string, at time.Time) error
	NotErased(ctx context.Context, ref string, block int64) error
	Tie(ctx context.Context, lookup, ref string) (string, error)
	TieAgain(ctx context.Context, lookup, ref string) error
	Untied(ctx context.Context) ([]string, error)
	Same(ctx context.Context, ref string) ([]string, error)
	Refs(ctx context.Context, lookup string) ([]string, error)
	Untie(ctx context.Context, ref string) error
	Key(ctx context.Context) (string, error)
	AddKey(ctx context.Context, sealed string) error
}

// Chain reads the blocks of the ledger. A ledger.Reader is one.
type Chain interface {
	Block(ctx context.Context, n int64) (*ledger.Block, error)
	Blocks(ctx context.Context, n int64, each func(b *ledger.Block) error) error
}

// Appender writes into the ledger. *ledger.Ledger is one.
type Appender interface {
	Append(ctx context.Context, entries ...record.Value) (*ledger.Receipt, error)
}

// Options are what the package works with. All are needed.
type Options struct {
	Objects Objects
	Sealer  Sealer
	Rows    Rows
	Chain   Chain
	Ledger  Appender
	Alerts  ledger.Alerts
	Clock   clock.Clock
	Tenant  string
	// Names, when set, tells the name that goes into a new opening.
	Names Names
}

// Persons gives references and keeps their openings.
type Persons struct {
	o Options

	// applying is held while blocks are applied.
	applying sync.Mutex

	mu sync.Mutex
	// sealed is the row that key was opened from.
	sealed string
	key    []byte
	// ended are the tombstones that were read in the ledger.
	ended map[domain.Erased]bool
	state watch

	// unopened are the references without a lookup that were looked at and that nothing opened. An act leaves them to
	// the sweep.
	unopened map[string]bool
	// unnamed are the references whose newest opening has no name and that wait for one, and nameless who was asked for
	// and has none, with the time of the answer.
	unnamed  map[string]Person
	nameless map[who]time.Time
}

// New makes a Persons.
func New(o Options) *Persons {
	return &Persons{o: o, ended: map[domain.Erased]bool{}, unopened: map[string]bool{}, unnamed: map[string]Person{}, nameless: map[who]time.Time{}, state: watch{differ: map[string]bool{}, told: map[string]bool{DifferAlert: true, MissingAlert: true}}}
}

// Append writes the entries of an act that names people. entries is given their references, in the order of people. The
// commitment of each stands in the ledger before the act, or before it in the same block. After an error of entries nothing
// is written.
func (s *Persons) Append(ctx context.Context, people []Person, entries func(refs []string) ([]record.Value, error)) (*ledger.Receipt, error) {
	for _, p := range people {
		if err := p.check(); err != nil {
			return nil, err
		}
	}
	if err := s.catchUp(ctx); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, appendFor)
	defer cancel()
	var refs []string
	var all []record.Value
	known := map[Person]string{}
	for _, p := range people {
		ref, ok := known[p]
		if !ok {
			var commit string
			var err error
			if ref, commit, err = s.reference(ctx, p); err != nil {
				return nil, err
			}
			known[p] = ref
			if commit != "" {
				all = append(all, record.ObjectValue(record.Field("kind", record.TextValue(ledger.KindPerson)),
					record.Field("ref", record.TextValue(ref)), record.Field("commit", record.TextValue(commit))))
			}
		}
		refs = append(refs, ref)
	}
	act, err := entries(refs)
	if err != nil {
		return nil, err
	}
	return s.o.Ledger.Append(ctx, append(all, act...)...)
}

// reference gives the reference of a person, and a commitment when the ledger does not have the one of today.
func (s *Persons) reference(ctx context.Context, p Person) (ref, commit string, err error) {
	lookup, err := s.lookup(ctx, p)
	if err != nil {
		return "", "", err
	}
	for range tries {
		if ref, err = s.o.Rows.Tie(ctx, lookup, newRef()); err != nil {
			return "", "", unavailable(err)
		}
		var ok bool
		if commit, ok, err = s.commitment(ctx, ref, p); err != nil || ok {
			return ref, commit, err
		}
		// The reference is erased. The person gets a new one.
		if err := s.o.Rows.Untie(ctx, ref); err != nil {
			return "", "", unavailable(err)
		}
	}
	return "", "", unavailable(errEnds)
}

// commitment gives what must go into the ledger before the reference is used, or an empty text. It gives false when the
// reference is erased. Nothing but a tombstone ends a reference: one whose openings are gone gets a new opening, so that an
// erasure finds everything that was ever kept of the person.
func (s *Persons) commitment(ctx context.Context, ref string, p Person) (string, bool, error) {
	commitments, erased, err := s.of(ctx, ref)
	if err != nil || erased {
		return "", false, err
	}
	there, err := s.list(ctx, ref)
	if err != nil {
		return "", false, err
	}
	number := len(commitments) + 1
	if len(there) > 0 {
		number = max(number, there[len(there)-1].number+1)
	}
	// The newest commitment of the ledger counts, whatever number its opening has.
	if len(commitments) > 0 {
		newest := commitments[len(commitments)-1].Commit
		if o, ok := matching(there, newest); ok {
			got, commit, err := s.open(ctx, o)
			if errors.Is(err, ErrUnavailable) {
				return "", false, err
			}
			if err == nil && commit == newest && same(got, p) {
				if got.Name == "" {
					s.wait(ref, p)
				}
				return "", true, nil
			}
		}
	}
	// A new opening is due. An act knows no name: it is asked for once, here, and the act does not wait for it.
	if p.Name == "" {
		var later bool
		if p.Name, later = s.ask(ctx, p); later {
			defer s.wait(ref, p)
		}
	}
	// Another copy may have written the opening just now, or one that ended before the ledger had the commitment.
	for _, o := range slices.Backward(there) {
		if s.o.Clock.Now().Sub(o.modified) >= freshFor || inLedger(commitments, o) {
			continue
		}
		got, commit, err := s.open(ctx, o)
		if errors.Is(err, ErrUnavailable) {
			return "", false, err
		}
		if err == nil && got == p {
			return commit, true, nil
		}
	}
	mine, commit, err := s.write(ctx, ref, number, p)
	if err != nil {
		return "", false, err
	}
	// The person may have been erased since. The tombstone stands in the ledger before an opening is removed, so this look
	// finds it, or the erasure finds the opening.
	if err := s.apply(ctx); err != nil {
		return "", false, err
	}
	if _, erased, err = s.of(ctx, ref); err != nil {
		return "", false, err
	}
	if erased {
		return "", false, s.remove(ctx, []object{mine})
	}
	return commit, true, nil
}

func inLedger(commitments []domain.Commitment, o object) bool {
	return slices.ContainsFunc(commitments, func(c domain.Commitment) bool { return partOf(c.Commit) == o.part })
}

// of gives the commitments of a reference, the newest last, and whether the ledger has its tombstone.
func (s *Persons) of(ctx context.Context, ref string) ([]domain.Commitment, bool, error) {
	commitments, block, err := s.o.Rows.Of(ctx, ref)
	if err != nil {
		return nil, false, unavailable(err)
	}
	if block == 0 {
		return commitments, false, nil
	}
	erased, err := s.confirmed(ctx, ref, block)
	return commitments, erased, err
}

// confirmed looks for the tombstone in the block that a row names. Nothing is destroyed because a table says so: a row
// that the ledger does not bear out is removed.
func (s *Persons) confirmed(ctx context.Context, ref string, block int64) (bool, error) {
	e := domain.Erased{Ref: ref, Block: block}
	s.mu.Lock()
	known := s.ended[e]
	s.mu.Unlock()
	if known {
		return true, nil
	}
	b, err := s.o.Chain.Block(ctx, block)
	if err != nil {
		return false, err
	}
	if _, erased := said(b); slices.Contains(erased, e) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.ended[e] = true
		return true, nil
	}
	logx.Event(ctx, "persons.no_such_tombstone")
	if err := s.o.Rows.NotErased(ctx, ref, block); err != nil {
		return false, unavailable(err)
	}
	return false, nil
}

// lookup is what finds a person whose id is given. Without the key nobody can try ids against it.
func (s *Persons) lookup(ctx context.Context, p Person) (string, error) {
	key, err := s.lookupKey(ctx)
	if err != nil {
		return "", err
	}
	text, err := record.ObjectValue(record.Field("id", record.TextValue(p.ID)), record.Field("kind", record.TextValue(p.Kind))).Canonical()
	if err != nil {
		return "", ErrRefused
	}
	m := hmac.New(sha512.New384, key)
	_, _ = m.Write(text) // never fails
	return hex.EncodeToString(m.Sum(nil)), nil
}

// lookupKey opens the key of the lookups, and makes it when there is none. Of several made at once one stays. The row is
// read each time, because a database that was put back can hold another.
func (s *Persons) lookupKey(ctx context.Context) ([]byte, error) {
	place := "vor_person_key/" + s.o.Tenant + "/sealed_key"
	sealed, err := s.o.Rows.Key(ctx)
	if err != nil {
		return nil, unavailable(err)
	}
	if sealed == "" {
		raw := make([]byte, 32)
		_, _ = rand.Read(raw) // never fails
		made, err := s.o.Sealer.Seal(ctx, sealKey, raw, place)
		clear(raw)
		if err != nil {
			return nil, unavailable(err)
		}
		if err := s.o.Rows.AddKey(ctx, made); err != nil {
			return nil, unavailable(err)
		}
		if sealed, err = s.o.Rows.Key(ctx); err != nil {
			return nil, unavailable(err)
		}
	}
	s.mu.Lock()
	key, same := s.key, s.sealed == sealed
	s.mu.Unlock()
	if same && key != nil {
		return key, nil
	}
	if key, err = s.o.Sealer.Open(ctx, sealKey, sealed, place); err != nil {
		return nil, unavailable(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.key, s.sealed = key, sealed
	return key, nil
}

// said is what a block says about persons.
func said(b *ledger.Block) (commitments []domain.Commitment, erased []domain.Erased) {
	for i, e := range b.Entries {
		ref, _ := e.Value.Get("ref").Text()
		if !ids.Valid(ref, prefix) {
			continue
		}
		switch e.Kind {
		case ledger.KindPerson:
			commit, _ := e.Value.Get("commit").Text()
			if _, ok := record.ParseHash(commit); ok {
				commitments = append(commitments, domain.Commitment{Ref: ref, Commit: commit, Block: b.N, Place: i})
			}
		case kindTombstone:
			erased = append(erased, domain.Erased{Ref: ref, Block: b.N})
		}
	}
	return commitments, erased
}

// catchUp brings the tables up to the ledger and its openings, so that nobody gets a second reference because a row was
// lost.
func (s *Persons) catchUp(ctx context.Context) error {
	if err := s.apply(ctx); err != nil {
		return err
	}
	return s.tieAgain(ctx, false)
}

// again gives the references that are looked at now, and forgets the ones that have a lookup again. An act leaves out
// what was looked at since it lost its lookup and that nothing opened: the sweep of each minute looks at those.
func (s *Persons) again(untied []string, sweep bool) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	still := make(map[string]bool, len(s.unopened))
	var out []string
	for _, ref := range untied {
		if s.unopened[ref] {
			still[ref] = true
			if !sweep {
				continue
			}
		}
		out = append(out, ref)
	}
	s.unopened = still
	return out
}

// tieAgain finds the persons of the references that lost their lookup, which an older database does. The openings say who
// they are. A reference that nothing opens stays without. sweep says that the sweep asks, which looks at every one.
func (s *Persons) tieAgain(ctx context.Context, sweep bool) error {
	untied, err := s.o.Rows.Untied(ctx)
	if err != nil {
		return unavailable(err)
	}
	for _, ref := range s.again(untied, sweep) {
		there, err := s.list(ctx, ref)
		if err != nil {
			return err
		}
		tied := false
		for _, o := range slices.Backward(there) {
			p, _, err := s.open(ctx, o)
			if errors.Is(err, ErrUnavailable) {
				return err
			}
			if err != nil {
				continue
			}
			lookup, err := s.lookup(ctx, p)
			if err != nil {
				return err
			}
			if err := s.o.Rows.TieAgain(ctx, lookup, ref); err != nil {
				return unavailable(err)
			}
			logx.Event(ctx, "persons.tied_again")
			tied = true
			break
		}
		s.mu.Lock()
		if tied {
			delete(s.unopened, ref)
		} else {
			s.unopened[ref] = true
		}
		s.mu.Unlock()
	}
	return nil
}

// References gives every reference of the person that has this one, itself included. There is more than one only when the
// person acted while the store could not say who an older reference is. An erasure needs a tombstone for each.
func (s *Persons) References(ctx context.Context, ref string) ([]string, error) {
	if err := s.catchUp(ctx); err != nil {
		return nil, err
	}
	refs, err := s.o.Rows.Same(ctx, ref)
	if err != nil {
		return nil, unavailable(err)
	}
	return refs, nil
}

// Find gives every reference that a person or a key has now, and none for one that never acted. It makes none.
func (s *Persons) Find(ctx context.Context, p Person) ([]string, error) {
	if err := p.check(); err != nil {
		return nil, err
	}
	if err := s.catchUp(ctx); err != nil {
		return nil, err
	}
	lookup, err := s.lookup(ctx, p)
	if err != nil {
		return nil, err
	}
	refs, err := s.o.Rows.Refs(ctx, lookup)
	if err != nil {
		return nil, unavailable(err)
	}
	return refs, nil
}

// apply brings the tables up to the newest block.
func (s *Persons) apply(ctx context.Context) error {
	s.applying.Lock()
	defer s.applying.Unlock()
	// Another copy that was first is no failure while the tables move forward: only a try that finds them where an
	// earlier one did, or before that, counts.
	stood := int64(-1)
	for left := tries; left > 0; {
		at, err := s.applyOnce(ctx)
		if !errors.Is(err, errMoved) {
			return err
		}
		if at > stood {
			stood = at
		} else {
			left--
		}
	}
	return unavailable(errMoved)
}

// applyOnce applies the blocks after the one that the tables stand at, and says which one that was.
func (s *Persons) applyOnce(ctx context.Context) (int64, error) {
	from, err := s.o.Rows.Applied(ctx)
	if err != nil {
		return 0, unavailable(err)
	}
	at := from
	last := from
	var commitments []domain.Commitment
	var erased []domain.Erased
	flush := func() error {
		if last == from {
			return nil
		}
		ok, err := s.o.Rows.Apply(ctx, from, last, commitments, erased)
		if err != nil {
			return unavailable(err)
		}
		if !ok {
			return errMoved
		}
		from, commitments, erased = last, nil, nil
		return nil
	}
	err = s.o.Chain.Blocks(ctx, from, func(b *ledger.Block) error {
		c, e := said(b)
		commitments, erased, last = append(commitments, c...), append(erased, e...), b.N
		if last-from >= applyBlocks {
			return flush()
		}
		return nil
	})
	if errors.Is(err, errMoved) {
		return at, err
	}
	// What was read before a fault counts: a tombstone must not wait for a block that does not open.
	return at, errors.Join(err, flush())
}

// Open gives the person that a commitment of a reference was made for.
func (s *Persons) Open(ctx context.Context, ref, commit string) (Person, error) {
	if _, ok := record.ParseHash(commit); !ok || !ids.Valid(ref, prefix) {
		return Person{}, ErrNotOpened
	}
	there, err := s.list(ctx, ref)
	if err != nil {
		return Person{}, err
	}
	o, ok := matching(there, commit)
	if !ok {
		return Person{}, ErrNotOpened
	}
	p, is, err := s.open(ctx, o)
	if err == nil && is != commit {
		err = ErrDiffers
	}
	if errors.Is(err, ErrDiffers) {
		s.differs(ctx, ref)
	}
	if err != nil {
		return Person{}, err
	}
	return p, nil
}

// Erase destroys the openings of a reference whose tombstone is in the ledger, and what finds its person. A sweep does it
// again each minute.
func (s *Persons) Erase(ctx context.Context, ref string) error {
	if err := s.apply(ctx); err != nil {
		return err
	}
	_, erased, err := s.of(ctx, ref)
	if err != nil {
		return err
	}
	if !erased {
		return ErrNoTombstone
	}
	there, err := s.list(ctx, ref)
	if err != nil {
		return err
	}
	if err := s.remove(ctx, there); err != nil {
		return err
	}
	if err := s.o.Rows.Removed(ctx, ref, s.o.Clock.Now()); err != nil {
		return unavailable(err)
	}
	logx.Event(ctx, "persons.erased")
	return nil
}

// Introduce gives the reference of a person and the entry that ties it to who they are, for an act that is written while the
// ledger is behind its copies. What the tables say of the ledger does not count then, so the entry always comes along: the
// ledger may have it already, and a second one harms nothing.
func (s *Persons) Introduce(ctx context.Context, p Person) (ref string, entry record.Value, err error) {
	if err := p.check(); err != nil {
		return "", record.Value{}, err
	}
	lookup, err := s.lookup(ctx, p)
	if err != nil {
		return "", record.Value{}, err
	}
	for range tries {
		if ref, err = s.o.Rows.Tie(ctx, lookup, newRef()); err != nil {
			return "", record.Value{}, unavailable(err)
		}
		_, erased, err := s.o.Rows.Of(ctx, ref)
		if err != nil {
			return "", record.Value{}, unavailable(err)
		}
		if erased > 0 {
			// Also when the tombstone is among what is lost: an erased reference is never used again.
			if err := s.o.Rows.Untie(ctx, ref); err != nil {
				return "", record.Value{}, unavailable(err)
			}
			continue
		}
		commit, err := s.opened(ctx, ref, p)
		if err != nil {
			return "", record.Value{}, err
		}
		return ref, record.ObjectValue(record.Field("kind", record.TextValue(ledger.KindPerson)), record.Field("ref", record.TextValue(ref)),
			record.Field("commit", record.TextValue(commit))), nil
	}
	return "", record.Value{}, unavailable(errEnds)
}

// opened gives the commitment of the newest opening that says who the person is, and writes one where there is none.
func (s *Persons) opened(ctx context.Context, ref string, p Person) (string, error) {
	there, err := s.list(ctx, ref)
	if err != nil {
		return "", err
	}
	number := 1
	for _, o := range slices.Backward(there) {
		number = max(number, o.number+1)
		got, commit, err := s.open(ctx, o)
		if errors.Is(err, ErrUnavailable) {
			return "", err
		}
		if err == nil && same(got, p) {
			return commit, nil
		}
	}
	_, commit, err := s.write(ctx, ref, number, p)
	return commit, err
}
