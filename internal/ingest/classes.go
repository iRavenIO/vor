package ingest

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

const (
	// mostDays is the longest floor and the longest end of a class.
	mostDays = 36_500
	// lastCall is how long before a change counts it can no longer be taken back: the block of the withdrawal must still
	// have a time before it.
	lastCall = time.Minute
)

func init() {
	errs.Register("floor_lowered", 409, "The floor of a class only rises.")
	errs.Register("ground_lowered", 409, "The ground law or claims does not become policy.")
	errs.Register("change_pending", 409, "Another change waits for its time or for a second person. It can be withdrawn.")
	errs.Register("class_built_in", 409, "Vör itself gives this class its floor. Nobody changes it or puts a sender in it.")
	errs.Register("class_not_found", 404, "No such class counts yet.")
	errs.Register("nothing_pending", 404, "No change waits that could be withdrawn.")
	errs.Register("change_not_found", 404, "No such change waits for a second person.")
}

// ClassAsked is what a class is to say.
type ClassAsked struct {
	Class   string `json:"class,omitempty"`
	MinDays int64  `json:"min_days"`
	MaxDays int64  `json:"max_days,omitempty"`
	Ground  string `json:"ground"`
}

func (c ClassAsked) check() error {
	switch {
	case !classForm.MatchString(c.Class):
		return httpx.Invalid("class")
	case c.Class == domain.ActsClass:
		return errs.New("class_built_in")
	case c.MinDays < 0 || c.MinDays > mostDays:
		return httpx.Invalid("min_days")
	case c.MaxDays != 0 && (c.MaxDays < c.MinDays || c.MaxDays > mostDays):
		return httpx.Invalid("max_days")
	case !slices.Contains([]string{"law", "claims", "policy"}, c.Ground):
		return httpx.Invalid("ground")
	}
	return nil
}

// pending gives the change of a class that does not count yet, or nil.
func (r rules) pending(class string, at int64) *domain.ClassChange {
	changes := r.classes[class]
	if len(changes) == 0 || changes[len(changes)-1].Counts() <= at {
		return nil
	}
	return &changes[len(changes)-1]
}

// after tells what an asked change does to the class: there is the newest change when it says the same already.
func (r rules) after(c ClassAsked, at int64) (there *domain.ClassChange, err error) {
	changes := r.classes[c.Class]
	if len(changes) == 0 {
		return nil, nil
	}
	last := changes[len(changes)-1]
	switch {
	case last.MinDays == c.MinDays && last.MaxDays == c.MaxDays && last.Ground == c.Ground:
		return &last, nil
	case r.pending(c.Class, at) != nil:
		return nil, errs.New("change_pending")
	case c.MinDays < last.MinDays:
		return nil, errs.New("floor_lowered")
	case c.Ground == "policy" && last.Ground != "policy":
		return nil, errs.New("ground_lowered")
	}
	return nil, nil
}

// PutClass makes or changes a class. It counts from the days of the delay on. Where two persons are needed it waits for the
// second one first, and then asked has an id.
func (s *Service) PutClass(ctx context.Context, by caller, c ClassAsked) (is domain.ClassChange, asked domain.Asked, err error) {
	if err := c.check(); err != nil {
		return is, asked, err
	}
	if s.Asking.Two() && by.second == nil {
		now, err := s.rules(ctx)
		if err != nil {
			return is, asked, err
		}
		there, err := now.after(c, s.Clock.Now().UnixMicro())
		if err != nil {
			return is, asked, err
		}
		if there != nil {
			return *there, asked, nil
		}
		asked, err = s.askChange(ctx, by, askedClass+c.Class, wanted{Class: &c})
		return is, asked, err
	}
	_, err = s.rule(ctx, by, "", func(state) ([]record.Member, error) {
		now := s.Clock.Now()
		there, err := s.Rules.view().after(c, now.UnixMicro())
		if err != nil {
			return nil, err
		}
		if there != nil {
			is = *there
			return nil, nil
		}
		is = domain.ClassChange{Class: c.Class, MinDays: c.MinDays, MaxDays: c.MaxDays, Ground: c.Ground, From: s.from(now)}
		members := []record.Member{text("kind", ledger.KindRetention), text("class", c.Class), record.Field("min_days", record.WholeValue(c.MinDays))}
		if c.MaxDays != 0 {
			members = append(members, record.Field("max_days", record.WholeValue(c.MaxDays)))
		}
		return append(members, text("ground", c.Ground), record.Field("from", record.WholeValue(is.From))), nil
	})
	return is, asked, err
}

// from is the time from which a change of now counts.
func (s *Service) from(now time.Time) int64 {
	return now.Add(time.Duration(s.DelayDays()) * day).UnixMicro()
}

// rules gives the rules as the ledger says them now.
func (s *Service) rules(ctx context.Context) (rules, error) {
	if err := s.Ledger.Follow(ctx); err != nil {
		return rules{}, err
	}
	if err := s.Rules.Ready(ctx); err != nil {
		return rules{}, err
	}
	return s.Rules.view(), nil
}

// WithdrawClass takes back the change of a class that does not count yet, or the wish for one that no second person confirmed.
func (s *Service) WithdrawClass(ctx context.Context, by caller, class string) error {
	wished, err := s.unaskedChange(ctx, askedClass+class)
	if err != nil {
		return err
	}
	_, err = s.rule(ctx, by, "", func(state) ([]record.Member, error) {
		at := s.Clock.Now().UnixMicro()
		waits := s.Rules.view().pending(class, at+lastCall.Microseconds())
		if waits == nil && wished {
			return nil, nil
		}
		if waits == nil {
			return nil, errs.New("nothing_pending")
		}
		return []record.Member{text("kind", ledger.KindWithdrawn), text("class", class), record.Field("from", record.WholeValue(waits.From))}, nil
	})
	return err
}

// Move puts a sender in another class. What is received from the days of the delay on has it. The class that the sender has
// takes back a move that waits.
func (s *Service) Move(ctx context.Context, by caller, id, class string) (is domain.Sender, asked domain.Asked, err error) {
	if !classForm.MatchString(class) {
		return is, asked, httpx.Invalid("class")
	}
	if class == domain.ActsClass {
		return is, asked, errs.New("class_built_in")
	}
	now, err := s.rules(ctx)
	if err != nil {
		return is, asked, err
	}
	if !now.counts(class, s.Clock.Now().UnixMicro()) {
		return is, asked, errs.New("class_not_found")
	}
	wait := false
	is, err = s.change(ctx, by, id, func() {}, func(_ state, is domain.Sender) (entries, error) {
		at := s.Clock.Now()
		waits, back := is.NextFrom > at.UnixMicro(), false
		switch {
		case is.State == domain.SenderRetired:
			return nil, errs.New("sender_retired")
		case is.State == domain.SenderPending:
			return nil, errs.New("version_conflict")
		case waits && class == is.Next:
			return nil, nil
		case waits && class == is.Class:
			if is.NextFrom <= at.Add(lastCall).UnixMicro() {
				return nil, errs.New("nothing_pending")
			}
			back = true
		case waits:
			return nil, errs.New("change_pending")
		case class == is.ClassAt(at.UnixMicro()):
			_, err := s.unaskedChange(ctx, askedMove+is.ID)
			return nil, err
		case s.Asking.Two() && by.second == nil:
			wait = true
			return nil, nil
		}
		return func(refs []string) ([]record.Value, error) {
			more := append([]record.Member{text("class", class)}, by.confirmed(refs)...)
			if !back {
				more = append(more, record.Field("from", record.WholeValue(s.from(at))))
			}
			return []record.Value{entry(actClassed, is.ID, is.DeviceID, by.by(refs), more...)}, nil
		}, nil
	})
	if err == nil && wait {
		asked, err = s.askChange(ctx, by, askedMove+is.ID, wanted{Sender: is.ID, To: class})
	}
	if err == nil {
		s.Rules.kick() // the alert follows
	}
	return is, asked, err
}

// counts tells whether a class counts at a time, so that a sender can have it.
func (r rules) counts(class string, at int64) bool {
	return class == domain.DefaultClass || domain.ClassAt(r.classes[class], at).Class != ""
}

// acted is when the ledger says last that a reference acted.
type acted struct {
	at    int64
	read  bool
	users int
	// devices are those of the senders that an entry names together with the reference, and gone says that a tombstone
	// ended the opening.
	devices map[string]bool
	gone    bool
}

// take takes up what a block says of the reference.
func (a *acted) take(b *ledger.Block, ref string) {
	for _, e := range b.Entries {
		if erasedRef(e) == ref {
			a.gone = true
		}
		if !actedIn(e, ref) {
			continue
		}
		a.at = max(a.at, b.At)
		if device, _ := e.Value.Get("device_id").Text(); device != "" {
			if a.devices == nil {
				a.devices = map[string]bool{}
			}
			a.devices[device] = true
		}
	}
}

// keepsOpening tells why the opening of a reference stays now: a hold covers an entry that names it, or the class acts does.
func (r rules) keepsOpening(ref string, a acted, now time.Time) Kept {
	for _, id := range slices.Sorted(maps.Keys(r.holds)) {
		if h := r.holds[id]; h.Covers("", "", ref) || a.devices[h.Device] {
			return Kept{Reason: KeptHeld, Hold: id}
		}
	}
	until := a.at + domain.ActsFloor(r.classes, now.UnixMicro())*day.Microseconds()
	if a.at == 0 || now.UnixMicro() >= until {
		return Kept{}
	}
	return Kept{Reason: KeptActs, Until: until}
}

// actedIn tells whether an entry names a reference as who acted, for whom, or who confirmed it.
func actedIn(e ledger.Entry, ref string) bool {
	for _, member := range []string{"by", "second"} {
		for _, name := range []string{"ref", "for"} {
			if is, _ := e.Value.Get(member).Get(name).Text(); is == ref {
				return true
			}
		}
	}
	return false
}

// erasedRef gives the reference whose opening an entry ends, or "".
func erasedRef(e ledger.Entry) string {
	if e.Kind != ledger.KindTombstone {
		return ""
	}
	ref, _ := e.Value.Get("ref").Text()
	return ref
}

// Actor reads in the whole ledger when a reference acted last. Until done is called, the judge knows it and refuses the
// tombstone of the reference while the class acts keeps its opening. Without this it refuses every one.
func (r *Rules) Actor(ctx context.Context, ref string) (done func(), err error) {
	r.mu.Lock()
	a := r.actors[ref]
	if a == nil {
		a = &acted{}
		r.actors[ref] = a
	}
	a.users++
	r.mu.Unlock()
	done = func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		if a.users--; a.users == 0 {
			delete(r.actors, ref)
		}
	}
	err = r.o.Chain.Blocks(ctx, 0, func(b *ledger.Block) error {
		r.mu.Lock()
		defer r.mu.Unlock()
		a.take(b, ref)
		return nil
	})
	if err != nil {
		done()
		return func() {}, unavailable(err)
	}
	r.mu.Lock()
	a.read = true
	r.mu.Unlock()
	return done, nil
}

// keepsActor tells why the opening of a reference may not end now: the class acts covers an entry that names it. It is
// called with the lock. earlier are the entries that come before in the same block.
func (r *Rules) keepsActor(ref string, now rules, earlier [][]ledger.Entry) error {
	a := r.actors[ref]
	if a == nil || !a.read {
		return errNotReady
	}
	if a.gone {
		return errMoved
	}
	at := r.o.Clock.Now()
	is := *a
	for _, entries := range earlier {
		switch {
		case slices.ContainsFunc(entries, func(e ledger.Entry) bool { return erasedRef(e) == ref }):
			return errMoved
		case slices.ContainsFunc(entries, func(e ledger.Entry) bool { return actedIn(e, ref) }):
			is.at = at.UnixMicro()
		}
	}
	switch kept := now.keepsOpening(ref, is, at); kept.Reason {
	case "":
		return nil
	case KeptHeld:
		return errs.New("held", map[string]any{"hold": kept.Hold})
	default:
		return errs.New("retained", map[string]any{"until": time.UnixMicro(kept.Until).UTC().Format(time.RFC3339)})
	}
}

// ConfirmChange carries out a change of a class or a move of a sender that another member asked for. The entry names both.
func (s *Service) ConfirmChange(ctx context.Context, by caller, id string) (is domain.ClassChange, moved domain.Sender, err error) {
	if !ids.Valid(id, "vac") {
		return is, moved, errs.New("change_not_found")
	}
	said, asked, err := s.second(ctx, by, id)
	if errors.Is(err, errNotAsked) {
		err = errs.New("change_not_found")
	}
	if err != nil {
		return is, moved, err
	}
	first := said.first(&by)
	if said.Change.Class != nil {
		is, _, err = s.PutClass(ctx, first, *said.Change.Class)
	} else {
		moved, _, err = s.Move(ctx, first, said.Change.Sender, said.Change.To)
	}
	if err == nil {
		s.unasked(ctx, asked.Sender, asked.Stream)
	}
	return is, moved, err
}
