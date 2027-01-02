package ingest

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/note"
)

const (
	// eraseEvery is the time between two looks for an erasure that can go on.
	eraseEvery = time.Minute
	// eraseAgain is when one is tried again that waits for something without a date.
	eraseAgain = time.Hour
	// personErased is the reason in the note of a sender that was retired with the erasure of its owner.
	personErased = "The person who enrolled this sender is erased."
	// askedErase and askedErasePolicy stand in the table of the wishes where one for a deletion has its stream.
	askedErase       = "erase/"
	askedErasePolicy = "erase/policy/"
)

// Why something of a person stays although an erasure was asked for.
const (
	KeptHeld   = "held"
	KeptLaw    = "law"
	KeptClaims = "claims"
	KeptPolicy = "policy"
	// KeptActs is the class of the openings of those who acted.
	KeptActs = domain.ActsClass
)

// Stays is what the ledger still says after an erasure, and NotReached what an erasure in Vör does not end.
var (
	Stays = []string{
		"The reference of the person stays in the ledger. It names nobody, but it still joins the acts of one person without a name.",
		"The ids of the devices and of the streams stay, with counts, hashes and times.",
		"Somebody who knows the organisation may still guess from the times and the context who it was.",
	}
	NotReached = []string{
		"Files that were downloaded from Vör.",
		"What was sent on to another system.",
		"The name of the person in other services and on their own devices.",
	}
)

func init() {
	errs.Register("erasure_not_found", 404, "Nobody asked for the erasure of this person.")
}

// Kept is why something stays for now. Until is in microseconds, and 0 when no date is known. Hold names the hold.
type Kept struct {
	Reason string
	Until  int64
	Hold   string
}

// ErasedStream is a stream of a sender of the person. When it did not end and nothing keeps it, it is about to end.
type ErasedStream struct {
	Sender, Device, Stream string
	Ended                  bool
	Kept                   Kept
}

// ErasedNote is a note that the person wrote.
type ErasedNote struct {
	ID    string
	Ended bool
	Kept  Kept
}

// Erasure is how the erasure of a person stands, as the ledger says.
type Erasure struct {
	Ref string
	// Block and At say where the newest request lies. They are 0 when there is none.
	Block, At int64
	Streams   []ErasedStream
	Notes     []ErasedNote
	// OpeningEnded is the block of the tombstone of the opening, or 0.
	OpeningEnded int64
	OpeningKept  Kept
}

// Open tells whether something of the person did not end yet.
func (e Erasure) Open() bool {
	return e.OpeningEnded == 0 || slices.ContainsFunc(e.Streams, func(s ErasedStream) bool { return !s.Ended }) ||
		slices.ContainsFunc(e.Notes, func(n ErasedNote) bool { return !n.Ended })
}

// Offered tells whether two persons can end something now that a floor of the organisation's own keeps.
func (e Erasure) Offered() bool {
	return slices.ContainsFunc(e.Streams, func(s ErasedStream) bool { return s.Kept.Reason == KeptPolicy })
}

// next gives the earliest time at which something can end, and a zero time when something can end that no date keeps.
func (e Erasure) next() time.Time {
	first := int64(0)
	dated := true
	look := func(ended bool, kept Kept) {
		switch {
		case ended:
		case kept.Until == 0:
			dated = false
		case first == 0 || kept.Until < first:
			first = kept.Until
		}
	}
	for _, s := range e.Streams {
		look(s.Ended, s.Kept)
	}
	for _, n := range e.Notes {
		look(n.Ended, n.Kept)
	}
	look(e.OpeningEnded > 0, e.OpeningKept)
	if !dated || first == 0 {
		return time.Time{}
	}
	return time.UnixMicro(first)
}

// The states of a part of an erasure. What is kept or about to end is not over, and what ended may still be in a copy.
const (
	PartKept  = "kept"
	PartBegun = "begun"
	PartEnded = "ended"
)

// Shown gives a part of an erasure as the routes show it.
func (k Kept) Shown(ended bool) map[string]any {
	switch {
	case ended:
		return map[string]any{"state": PartEnded}
	case k.Reason == "":
		return map[string]any{"state": PartBegun}
	}
	out := map[string]any{"state": PartKept, "reason": k.Reason}
	if k.Until > 0 {
		out["until"] = stampOf(k.Until)
	}
	if k.Hold != "" {
		out["hold"] = k.Hold
	}
	return out
}

// Shown gives the erasure as the routes show it. The state is kept while anything stays, and begun after that.
func (e Erasure) Shown() map[string]any {
	streams, notes := []any{}, []any{}
	for _, s := range e.Streams {
		one := s.Kept.Shown(s.Ended)
		one["sender"], one["device_id"], one["stream"] = s.Sender, s.Device, s.Stream
		streams = append(streams, one)
	}
	for _, n := range e.Notes {
		one := n.Kept.Shown(n.Ended)
		one["id"] = n.ID
		notes = append(notes, one)
	}
	state := PartBegun
	if e.Open() {
		state = PartKept
	}
	return map[string]any{"ref": e.Ref, "state": state, "block": e.Block, "asked_at": stampOf(e.At), "streams": streams, "notes": notes,
		"opening": e.OpeningKept.Shown(e.OpeningEnded > 0), "offered": e.Offered(), "stays": Stays, "not_reached": NotReached}
}

// LastArrival gives the time after which no record of the person that came before the erasure can still come into the ledger.
func (e Erasure) LastArrival() time.Time { return time.UnixMicro(e.At).Add(waitFor) }

// personal is what the ledger says of one person.
type personal struct {
	ref            string
	known          bool
	acted          acted
	ended          int64
	block, at      int64
	streams        map[streamID]history
	notes          map[string]bool
	senders        []domain.Sender
	heldBy         func(device, stream string) string
	floor          func(h history, now time.Time) floor
	opening, aNote func(now time.Time) Kept
}

// readPersonals reads the whole ledger once and gives what it says of these references.
func readPersonals(ctx context.Context, chain Chain, refs ...string) (map[string]*personal, error) {
	out := map[string]*personal{}
	for _, ref := range refs {
		out[ref] = &personal{ref: ref, streams: map[streamID]history{}, notes: map[string]bool{}}
	}
	replay := NewReplay()
	err := chain.Blocks(ctx, 0, func(b *ledger.Block) error {
		if err := replay.Take(b); err != nil {
			return err
		}
		for _, p := range out {
			p.acted.take(b, p.ref)
			p.known = p.known || p.acted.at > 0
		}
		for _, e := range b.Entries {
			if id := stretchID(e); id.stream != "" && (e.Kind == ledger.KindSegment || e.Kind == ledger.KindTombstone) {
				if is, ok := replay.senders.device(id.device); ok && out[is.Owner] != nil {
					p := out[is.Owner]
					h, there := p.streams[id]
					if !there {
						h = history{device: id.device, stream: id.stream, owner: is.Owner}
					}
					p.streams[id] = h.entry(e, b.At)
				}
			}
			ref, _ := e.Value.Get("ref").Text()
			for _, p := range out {
				p.take(e, ref, b)
			}
		}
		return nil
	})
	if err != nil {
		return nil, unavailable(err)
	}
	rules := replay.rules
	for _, p := range out {
		for _, is := range replay.senders.sorted(nil) {
			// A person who came back after the request is not erased again without another one.
			if is.Owner == p.ref && (p.block == 0 || is.Block <= p.block) {
				p.senders = append(p.senders, is)
			}
		}
		p.heldBy = func(device, stream string) string { return rules.heldBy(device, stream, p.ref) }
		p.floor = func(h history, now time.Time) floor { return rules.floor(h, h.last(), now) }
		p.opening = func(now time.Time) Kept { return rules.keepsOpening(p.ref, p.acted, now) }
		p.aNote = func(time.Time) Kept {
			// A note is of no stream: a hold over everything keeps it.
			if id := rules.heldBy("", "", ""); id != "" {
				return Kept{Reason: KeptHeld, Hold: id}
			}
			return Kept{}
		}
	}
	return out, nil
}

// take takes up an entry that is about the person, or a note that they wrote.
func (p *personal) take(e ledger.Entry, ref string, b *ledger.Block) {
	if id := endedNote(e); id != "" {
		if _, theirs := p.notes[id]; theirs {
			p.notes[id] = true
		}
		return
	}
	if ref == p.ref {
		p.known = true
		switch e.Kind {
		case ledger.KindErasure:
			p.block, p.at = b.N, b.At
		case ledger.KindTombstone:
			p.ended = b.N
		}
	}
	id, _ := e.Value.Get("note").Text()
	if !ids.Valid(id, "vnt") {
		return
	}
	for _, name := range []string{"ref", "for"} {
		if by, _ := e.Value.Get("by").Get(name).Text(); by == p.ref {
			p.notes[id] = false
		}
	}
}

// stands gives how the erasure of the person stands at a time.
func (p *personal) stands(now time.Time) Erasure {
	out := Erasure{Ref: p.ref, Block: p.block, At: p.at, OpeningEnded: p.ended}
	var longest Kept
	for _, is := range p.senders {
		for id, h := range p.streams {
			if id.device != is.DeviceID || h.last() == 0 {
				continue
			}
			s := ErasedStream{Sender: is.ID, Device: id.device, Stream: id.stream, Ended: h.closed || h.ended >= h.last()}
			if !s.Ended {
				floor := p.floor(h, now)
				switch hold := p.heldBy(id.device, id.stream); {
				case hold != "":
					s.Kept = Kept{Reason: KeptHeld, Hold: hold}
				case floor.law > 0:
					s.Kept = Kept{Reason: floor.ground, Until: floor.law}
				case floor.own > 0:
					s.Kept = Kept{Reason: KeptPolicy, Until: floor.own}
				}
				// The opening stays as long as a duty keeps what the person's sender logged. A floor of the organisation's
				// own does not keep it.
				if s.Kept.Reason == KeptHeld || (s.Kept.Reason != KeptPolicy && longest.Reason != KeptHeld && s.Kept.Until > longest.Until) {
					longest = s.Kept
				}
			}
			out.Streams = append(out.Streams, s)
		}
	}
	slices.SortFunc(out.Streams, func(a, b ErasedStream) int {
		return strings.Compare(a.Device+" "+a.Stream, b.Device+" "+b.Stream)
	})
	for id, ended := range p.notes {
		n := ErasedNote{ID: id, Ended: ended}
		if !ended {
			n.Kept = p.aNote(now)
		}
		out.Notes = append(out.Notes, n)
	}
	slices.SortFunc(out.Notes, func(a, b ErasedNote) int { return strings.Compare(a.ID, b.ID) })
	if p.ended == 0 {
		out.OpeningKept = p.opening(now)
		if out.OpeningKept.Reason != KeptHeld && (longest.Reason == KeptHeld || longest.Until > out.OpeningKept.Until) {
			out.OpeningKept = longest
		}
	}
	return out
}

// ReadErasure gives how the erasure of a person stands, from the whole ledger.
func ReadErasure(ctx context.Context, chain Chain, ref string, now time.Time) (Erasure, error) {
	if !ids.Valid(ref, "vp") {
		return Erasure{}, errs.New("person_not_found")
	}
	all, err := readPersonals(ctx, chain, ref)
	if err != nil {
		return Erasure{}, err
	}
	switch p := all[ref]; {
	case !p.known:
		return Erasure{}, errs.New("person_not_found")
	case p.block == 0:
		return Erasure{}, errs.New("erasure_not_found")
	default:
		return p.stands(now), nil
	}
}

func (s *Service) chain() Chain { return s.Registry.heads.chain }

// references gives every reference of a person that the ledger knows, the one that was asked for first.
func (s *Service) references(ctx context.Context, ref string) ([]string, map[string]*personal, error) {
	if !ids.Valid(ref, "vp") {
		return nil, nil, errs.New("person_not_found")
	}
	if err := s.Ledger.Follow(ctx); err != nil {
		return nil, nil, err
	}
	all, err := s.People.References(ctx, ref)
	if err != nil {
		return nil, nil, err
	}
	refs := append([]string{ref}, slices.DeleteFunc(slices.Clone(all), func(is string) bool { return is == ref })...)
	read, err := readPersonals(ctx, s.chain(), refs...)
	if err != nil {
		return nil, nil, err
	}
	if !read[ref].known {
		return nil, nil, errs.New("person_not_found")
	}
	return refs, read, nil
}

// wants tells whether a request for the person would say something new.
func (s *Service) wants(p *personal) bool {
	if p.block == 0 {
		return true
	}
	senders, err := s.Registry.view()
	return err == nil && slices.ContainsFunc(senders.sorted(nil), func(is domain.Sender) bool { return is.Owner == p.ref && is.Block > p.block })
}

// Erase erases a person: their senders are retired, their streams and the notes that they wrote end, and then what says who
// they are is destroyed. What a hold or a floor keeps stays and ends by itself later. The ledger remembers the request.
// policy says that the floors which the organisation chose itself end for it, and needs a second person.
func (s *Service) Erase(ctx context.Context, by caller, ref, reason string, policy bool) (Erasure, error) {
	if policy && by.second == nil {
		return Erasure{}, errs.New("member_needed")
	}
	refs, read, err := s.references(ctx, ref)
	if err != nil {
		return Erasure{}, err
	}
	fresh := slices.DeleteFunc(slices.Clone(refs), func(is string) bool { return !s.wants(read[is]) })
	if len(fresh) > 0 {
		if err := s.request(ctx, by, fresh, reason); err != nil {
			return Erasure{}, err
		}
	}
	var first error
	for _, is := range refs {
		if err := s.erase(ctx, by, is, policy); err != nil && first == nil {
			first = err
		}
	}
	for _, name := range []string{askedErase + ref, askedErasePolicy + ref} {
		if policy || name == askedErase+ref {
			s.unasked(ctx, "", name)
		}
	}
	if first != nil {
		return Erasure{}, first
	}
	return ReadErasure(ctx, s.chain(), ref, s.Clock.Now())
}

// askedIn gives what an entry erasure says.
func askedIn(e ledger.Entry, n int64) domain.ErasureAsked {
	text := func(name string) string { t, _ := e.Value.Get(name).Text(); return t }
	return domain.ErasureAsked{Ref: text("ref"), Said: text("said"), Note: text("note"), Block: n}
}

// request writes an entry for each reference, all with one note.
func (s *Service) request(ctx context.Context, by caller, refs []string, reason string) error {
	var kept note.Note
	receipt, err := s.appended(ctx, by, func(people []string) ([]record.Value, error) {
		if kept.ID == "" {
			var err error
			if kept, err = s.Notes.Put(ctx, by.author(people), reason); err != nil {
				return nil, err
			}
		}
		var out []record.Value
		for _, ref := range refs {
			members := []record.Member{text("kind", ledger.KindErasure), text("ref", ref), text("said", kept.Said), text("note", kept.ID),
				record.Field("by", by.by(people))}
			out = append(out, record.ObjectValue(append(members, by.confirmed(people)...)...))
		}
		return out, nil
	})
	// A note may go only when no entry can name it.
	if kept.ID != "" && errors.Is(err, ledger.ErrDropped) {
		if err := s.Notes.Drop(context.WithoutCancel(ctx), kept); err != nil {
			logx.Event(ctx, "erasures.note_left")
		}
	}
	if err != nil {
		return err
	}
	// The next look at the ledger writes the rows too.
	var asked []domain.ErasureAsked
	for _, ref := range refs {
		asked = append(asked, domain.ErasureAsked{Ref: ref, Said: kept.Said, Note: kept.ID, Block: receipt.Block})
	}
	if err := s.Erasures.Note(ctx, asked); err != nil {
		logx.Event(ctx, "erasures.not_noted", logx.ErrorKind("store"))
	}
	return nil
}

// stays tells whether an error says that a hold or a floor keeps something, which is no failure of an erasure.
func stays(err error) bool {
	return errs.Is(err, "held") || errs.Is(err, "retained") || errors.Is(err, errMoved) || errs.Is(err, "version_conflict")
}

// erase ends what can end now of a person whose erasure the ledger asks for. It is safe to call again and from several
// copies: each tombstone is written once.
func (s *Service) erase(ctx context.Context, by caller, ref string, policy bool) error {
	read, err := readPersonals(ctx, s.chain(), ref)
	if err != nil {
		return err
	}
	p := read[ref]
	var faults []error
	fault := func(err error) {
		if err != nil && !stays(err) {
			faults = append(faults, err)
		}
	}
	var theirs []string
	for _, is := range p.senders {
		theirs = append(theirs, is.ID)
		if is.State != domain.SenderRetired {
			_, err := s.Retire(ctx, by, is.ID, personErased)
			fault(err)
		}
	}
	fault(s.Labels.Unlabel(ctx, theirs...))
	now := p.stands(s.Clock.Now())
	for _, is := range now.Streams {
		if is.Ended || (is.Kept.Reason != "" && (is.Kept.Reason != KeptPolicy || !policy)) {
			continue
		}
		_, err := s.tombstone(ctx, by, is.Sender, is.Stream, 0, domain.CauseErasure,
			func([]string) (note.Note, error) { return note.Note{}, nil }, func() {})
		fault(err)
		if err == nil {
			s.unasked(ctx, is.Sender, is.Stream)
		}
	}
	for _, is := range now.Notes {
		if !is.Ended && is.Kept.Reason == "" {
			_, err := s.removeNote(ctx, by, is.ID, domain.CauseErasure)
			fault(err)
		}
	}
	if len(faults) == 0 && now.OpeningEnded == 0 {
		fault(s.endOpening(ctx, by, ref))
	}
	return errors.Join(faults...)
}

// endOpening writes the tombstone of a reference when nothing keeps its opening, and destroys the opening. A tombstone without
// that is carried out by the sweep of the persons.
func (s *Service) endOpening(ctx context.Context, by caller, ref string) error {
	// What was written since the erasure began counts: the act of a person who erases themself is one.
	read, err := readPersonals(ctx, s.chain(), ref)
	if err != nil {
		return err
	}
	if read[ref].stands(s.Clock.Now()).OpeningKept.Reason != "" {
		return nil
	}
	if err := s.Rules.Ready(ctx); err != nil {
		return err
	}
	done, err := s.Rules.Actor(ctx, ref)
	if err != nil {
		return err
	}
	defer done()
	err = s.append(ctx, by, func(people []string) ([]record.Value, error) {
		members := []record.Member{text("kind", ledger.KindTombstone), text("ref", ref), text("cause", domain.CauseErasure), record.Field("by", by.by(people))}
		return []record.Value{record.ObjectValue(append(members, by.confirmed(people)...)...)}, nil
	})
	if err != nil {
		return err
	}
	if err := s.People.Erase(ctx, ref); err != nil {
		return err
	}
	// A package for an audit may say who the person is.
	taken, err := s.Deletions.Exports.Naming(ctx)
	if err != nil {
		return unavailable(err)
	}
	return s.Deletions.drop(ctx, taken)
}

// AskErasure keeps the wish to erase a person until another member confirms it. Nothing of it is in the ledger before that.
func (s *Service) AskErasure(ctx context.Context, by caller, ref, reason string, policy bool) (domain.Asked, error) {
	if err := by.member(); err != nil {
		return domain.Asked{}, err
	}
	if _, _, err := s.references(ctx, ref); err != nil {
		return domain.Asked{}, err
	}
	of := askedErase + ref
	if policy {
		of = askedErasePolicy + ref
	}
	return s.keepWish(ctx, domain.Asked{ID: ids.New("vda"), Stream: of}, wish{Member: by.owner, Key: by.key, Reason: reason, Erase: ref, Policy: policy})
}

// ConfirmErasure carries out an erasure that another member asked for. is tells whether the id is that of one.
func (s *Service) ConfirmErasure(ctx context.Context, by caller, id string) (out Erasure, is bool, err error) {
	said, _, err := s.second(ctx, by, id)
	if said.Erase == "" {
		return out, false, nil // the deletion of a stream gives its own answer
	}
	if err != nil {
		return out, true, err
	}
	out, err = s.Erase(ctx, said.first(&by), said.Erase, said.Reason, said.Policy)
	return out, true, err
}

// ErasureRows are the tables of the erasures. *store.Erasures is one.
type ErasureRows interface {
	Note(ctx context.Context, asked []domain.ErasureAsked) error
	Again(ctx context.Context) ([]domain.ErasureAsked, error)
	Done(ctx context.Context, ref string) error
}

// askAgain writes anew each request that a restore gave up, on the word of who accepted the restore. The reason is the one of
// the first time. Its text may be gone with the rest, and its hash stays.
func (s *Service) askAgain(ctx context.Context) error {
	rows, err := s.Erasures.Again(ctx)
	if err != nil {
		return unavailable(err)
	}
	for _, row := range rows {
		by := caller{ref: row.By, system: row.By == ""}
		err := s.append(ctx, by, func(people []string) ([]record.Value, error) {
			return []record.Value{record.ObjectValue(text("kind", ledger.KindErasure), text("ref", row.Ref), text("said", row.Said), text("note", row.Note),
				record.Field("by", by.by(people)))}, nil
		})
		if err != nil {
			return err
		}
		if err := s.Erasures.Done(ctx, row.Ref); err != nil {
			return unavailable(err)
		}
	}
	return nil
}

// erasing is what this copy knows of the erasures that the ledger asks for.
type erasing struct {
	mu sync.Mutex
	// read is the last block that was looked at, and due says when each erasure that did not end is tried again.
	read int64
	due  map[string]time.Time
}

// FinishErasures goes on with the erasures whose time has come. It is safe to call from several copies.
func (s *Service) FinishErasures(ctx context.Context) error {
	e := &s.erasing
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.due == nil {
		e.due = map[string]time.Time{}
	}
	if err := s.askAgain(ctx); err != nil {
		return err
	}
	var asked []domain.ErasureAsked
	last := e.read
	err := s.chain().Blocks(ctx, e.read, func(b *ledger.Block) error {
		for _, entry := range b.Entries {
			switch entry.Kind {
			case ledger.KindErasure:
				if is := askedIn(entry, b.N); ids.Valid(is.Ref, "vp") {
					e.due[is.Ref] = time.Time{}
					asked = append(asked, is)
				}
			case ledger.KindRelease:
				for ref := range e.due {
					e.due[ref] = time.Time{}
				}
			}
		}
		last = b.N
		return nil
	})
	if err == nil {
		err = s.Erasures.Note(ctx, asked)
	}
	if err != nil {
		return unavailable(err)
	}
	e.read = last
	now := s.Clock.Now()
	var refs []string
	for ref, at := range e.due {
		if !now.Before(at) {
			refs = append(refs, ref)
		}
	}
	if len(refs) == 0 {
		return nil
	}
	slices.Sort(refs)
	if err := s.Ledger.Follow(ctx); err != nil {
		return err
	}
	read, err := readPersonals(ctx, s.chain(), refs...)
	if err != nil {
		return err
	}
	var faults []error
	for _, ref := range refs {
		p := read[ref]
		is := p.stands(now)
		if is.Open() && (!now.Before(is.next()) || slices.ContainsFunc(p.senders, func(is domain.Sender) bool { return is.State != domain.SenderRetired })) {
			if err := s.erase(ctx, caller{system: true}, ref, false); err != nil {
				faults = append(faults, err)
			}
			if is, err = ReadErasure(ctx, s.chain(), ref, now); err != nil {
				faults = append(faults, err)
				continue
			}
		}
		waits, err := s.waits(ctx, p)
		if err != nil {
			faults = append(faults, err)
		}
		switch at := is.next(); {
		case !is.Open() && !waits && err == nil:
			delete(e.due, ref)
		case waits || err != nil || !at.After(now):
			e.due[ref] = now.Add(eraseAgain)
		default:
			e.due[ref] = at
		}
	}
	return errors.Join(faults...)
}

// waits tells whether records of the person came without a seal and are not in the ledger yet. They end after they are.
func (s *Service) waits(ctx context.Context, p *personal) (bool, error) {
	for _, is := range p.senders {
		waiting, err := s.Segments.Waiting(ctx, is.DeviceID)
		if err != nil {
			return false, unavailable(err)
		}
		for _, w := range waiting {
			if len(w) > 0 {
				return true, nil
			}
		}
	}
	return false, nil
}

// RunErasures goes on with the erasures at once and each minute until ctx ends.
func (s *Service) RunErasures(ctx context.Context) {
	tick := time.NewTicker(eraseEvery)
	defer tick.Stop()
	for {
		if err := s.FinishErasures(ctx); err != nil && ctx.Err() == nil {
			logx.Event(ctx, "erasures.not_finished")
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
