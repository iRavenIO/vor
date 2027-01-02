package ingest

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"slices"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/note"
	"github.com/iRavenIO/vor/internal/persons"
)

const (
	nonceLife = 5 * time.Minute
	// A used nonce is remembered for longer than it lives.
	usedLife = 2 * nonceLife

	enrolments = 6
	enrolLife  = time.Hour
	actFor     = time.Minute
)

func init() {
	errs.Register("sender_not_found", 404, "There is no such sender, or it is not the caller's.")
	errs.Register("sender_exists", 409, "This device id belongs to another owner or to other keys.")
	errs.Register("sender_retired", 409, "The sender is retired.")
	errs.Register("stream_not_found", 404, "The sender has no such stream.")
	errs.Register("stream_deleted", 410, "The stream was deleted. It takes nothing more, and nothing of it is given out.")
	errs.Register("note_not_found", 404, "There is no such note, or it was removed.")
	errs.Register("statement_refused", 422, "The key statement was not made for this installation and this challenge, or does not hold.")
	errs.Register("ledger_behind", 503, "The object store does not hold the ledger that was written. Nothing is written until that is put right.")
}

// People gives the persons their references. *persons.Persons is one.
type People interface {
	Append(ctx context.Context, people []persons.Person, entries func(refs []string) ([]record.Value, error)) (*ledger.Receipt, error)
	Find(ctx context.Context, p persons.Person) ([]string, error)
	// References gives every reference of the person that has this one, and Erase destroys the openings of one that has a
	// tombstone.
	References(ctx context.Context, ref string) ([]string, error)
	Erase(ctx context.Context, ref string) error
}

// Follower reads the newest blocks. *ledger.Ledger is one.
type Follower interface {
	Follow(ctx context.Context) error
	// Known takes a signed header that a sender holds, and fails when the store lacks its block.
	Known(ctx context.Context, signed []byte) error
}

// Labels keeps what the owners call their senders. *store.Senders is one.
type Labels interface {
	Label(ctx context.Context, id, label string) error
	// Unlabel takes the labels of these senders away.
	Unlabel(ctx context.Context, ids ...string) error
}

// entries gives the entries of an act, once the references of its people are known.
type entries = func(refs []string) ([]record.Value, error)

// Service does the acts on senders. All its members are needed.
type Service struct {
	Registry *Registry
	Ledger   Follower
	People   People
	Labels   Labels
	Notes    *note.Notes
	// Kept finds the notes again and removes them.
	Kept *NoteKeeper
	// Reviews keep the list of the reviews.
	Reviews *ReviewKeeper
	// Silence tells of the senders that send nothing.
	Silence *Silence
	// Renewer replaces the receipt keys.
	Renewer Renewer
	// Accepter and Introduced are what accepts a restore, and Again what it gave up.
	Accepter   Accepter
	Introduced Introduced
	Again      *Again
	// Deletions finishes what a tombstone begins.
	Deletions *Deleter
	// Asking keeps the deletions and the changes that wait for a second person.
	Asking *Asking
	// DelayDays is how many days ahead a change of a class or a move of a sender counts.
	DelayDays func() int64
	// Rules are what a deletion is judged by.
	Rules *Rules
	Cache cache.Client
	Hints *Hints
	Clock clock.Clock
	// Origin is the base address of the installation, for which a statement must be made.
	Origin string
	// AutoApprove tells whether an enrolment is approved at once.
	AutoApprove func() bool
	// Segments and Chain hold a batch: the one writes its stretch, the other its entry. Alerts may be nil.
	Segments Segments
	Chain    Appender
	Alerts   ledger.Alerts
	// MaxBatch gives the most bytes of a batch, and MaxWaiting and MaxWaitingSender the most bytes that may wait for a
	// seal in one stream and for one sender.
	MaxBatch, MaxWaiting, MaxWaitingSender func() int64
	// Index, when set, tells which block names a stream last. It only spares reading: the ledger says what the
	// head is.
	Index Index
	// Between, when set, is called while a batch is taken: with "found" when the waiting segments were found, and with
	// "copied" when the segments are written and the block is not yet. Tests set it.
	Between func(step string)

	// Erasures keep what a restore must not forget of the erasures.
	Erasures ErasureRows
	erasing  erasing
	counters
}

// caller is who calls: the owner of what it enrols, and who acts in the entries.
type caller struct {
	owner persons.Person
	// key is the key that acts, and nil when a user does. forUser tells whether it acts for the owner.
	key     *persons.Person
	forUser bool
	// hash stands for the owner and the key in the cache.
	hash string
	// ref is set for an act on the word of somebody whose reference is in the ledger already. Nothing else is set then.
	ref string
	// system is set for what Vör does by itself: nobody acts.
	system bool
	// second is who confirmed the act of this caller, where two persons are needed.
	second *caller
}

func callerOf(c credential.Caller) caller {
	var out caller
	if c.Kind == credential.Key {
		out.key = &persons.Person{ID: c.Key, Kind: persons.KindKey}
		out.owner = *out.key
	}
	if c.User != "" {
		out.owner, out.forUser = persons.Person{ID: c.User, Kind: persons.KindPerson}, true
	}
	out.hash = hashOf(out.owner.Kind + " " + out.owner.ID)
	return out
}

// people are those whose references the entry of an act needs, and by makes the member "by" of them.
func (c caller) people() []persons.Person {
	if c.ref != "" || c.system {
		return nil
	}
	out := []persons.Person{c.owner}
	if c.key != nil {
		out = append(out, *c.key)
	}
	if c.second != nil {
		out = append(out, c.second.people()...)
	}
	return out
}

// author is the reference of who acts.
func (c caller) author(refs []string) string {
	if c.key != nil {
		return refs[1]
	}
	return refs[0]
}

// confirmed gives the member "second" of an entry that two persons made, and nothing for one.
func (c caller) confirmed(refs []string) []record.Member {
	if c.second == nil {
		return nil
	}
	return []record.Member{record.Field("second", c.second.by(refs[len(refs)-len(c.second.people()):]))}
}

func (c caller) by(refs []string) record.Value {
	if c.system {
		return record.ObjectValue(text("kind", "system"))
	}
	if c.ref != "" {
		return record.ObjectValue(text("kind", persons.KindPerson), text("ref", c.ref))
	}
	if c.key == nil {
		return record.ObjectValue(text("kind", persons.KindPerson), text("ref", refs[0]))
	}
	members := []record.Member{text("kind", persons.KindKey), text("ref", refs[1])}
	if c.forUser {
		members = append(members, text("for", refs[0]))
	}
	return record.ObjectValue(members...)
}

func text(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }

func hashOf(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:])
}

func entry(act, id, device string, by record.Value, more ...record.Member) record.Value {
	return record.ObjectValue(append([]record.Member{text("kind", ledger.KindSender), text("act", act), text("id", id),
		text("device_id", device), record.Field("by", by)}, more...)...)
}

// fault makes the error that the caller gets.
func fault(ctx context.Context, err error) error {
	var known *errs.Error
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ledger.ErrBehind), errors.Is(err, ledger.ErrNewer):
		return errs.New("ledger_behind")
	case errors.Is(err, ledger.ErrKeysClosed):
		return errs.New("receipt_keys_closed")
	case errors.As(err, &known) && known.Code != "not_found", errors.Is(err, context.Canceled):
		return err
	}
	// No error text goes into the log: it could name what was sent.
	logx.Event(ctx, "senders.act_failed", logx.ErrorKind("store"))
	return errs.New("store_unavailable")
}

// current gives the senders after the newest block of the ledger.
func (s *Service) current(ctx context.Context) (state, error) {
	if err := s.Ledger.Follow(ctx); err != nil {
		return state{}, err
	}
	return s.Registry.view()
}

// Challenge makes a nonce for one statement of the caller.
func (s *Service) Challenge(ctx context.Context, by caller) (string, time.Time, error) {
	raw := make([]byte, domain.NonceBytes)
	_, _ = rand.Read(raw) // never fails
	nonce, ends := base64.StdEncoding.EncodeToString(raw), s.Clock.Now().Add(nonceLife)
	if err := s.Cache.Set(ctx, nonceKey(nonce), by.hash, nonceLife); err != nil {
		return "", time.Time{}, err
	}
	return nonce, ends, nil
}

func nonceKey(nonce string) string { return cache.Key("vor", "nonce", hashOf(nonce)) }

// use spends a nonce on a statement. The same statement may come again, since a caller that got no answer sends it again:
// it can only ever make the one sender.
func (s *Service) use(ctx context.Context, by caller, nonce, statement string) error {
	whose, there, err := s.Cache.Get(ctx, nonceKey(nonce))
	if err != nil {
		return err
	}
	if !there || whose != by.hash {
		return errs.New("statement_refused")
	}
	used := cache.Key("vor", "nonce-used", hashOf(nonce))
	first, err := s.Cache.SetNX(ctx, used, statement, usedLife)
	if err != nil || first {
		return err
	}
	if on, _, err := s.Cache.Get(ctx, used); err != nil {
		return err
	} else if on != statement {
		return errs.New("statement_refused")
	}
	return nil
}

func (s *Service) limit(ctx context.Context, by caller) error {
	n, err := s.Cache.Incr(ctx, cache.Key("vor", "enrol", by.hash), enrolLife)
	if err == nil && n > enrolments {
		return errs.New("rate_limited", map[string]any{"retry_after": int(enrolLife.Seconds())})
	}
	return err
}

// mine tells whether the caller is the owner of a sender.
func (s *Service) mine(ctx context.Context, by caller, is domain.Sender) (bool, error) {
	refs, err := s.People.Find(ctx, by.owner)
	return slices.Contains(refs, is.Owner), err
}

// Enrol takes a sender in, or gives the one that the caller enrolled before with these keys.
func (s *Service) Enrol(ctx context.Context, by caller, label, sort string, signed []byte) (domain.Sender, error) {
	st, err := domain.ReadStatement(signed, s.Origin)
	if err != nil {
		return domain.Sender{}, errs.New("statement_refused")
	}
	spent := false
	for range tries {
		now, err := s.current(ctx)
		if err != nil {
			return domain.Sender{}, err
		}
		if is, ok := now.device(st.DeviceID); ok {
			mine, err := s.mine(ctx, by, is)
			if err != nil {
				return domain.Sender{}, err
			}
			if !mine || !slices.Equal(is.KeyIDs(), (domain.Sender{Keys: st.Keys}).KeyIDs()) {
				return domain.Sender{}, errs.New("sender_exists")
			}
			if is.State == domain.SenderRetired {
				return is, nil // its label may have gone with its owner
			}
			// Also when it was there before: the answer to an enrolment can be lost before the label is kept.
			return is, s.Labels.Label(ctx, is.ID, label)
		}
		if !spent {
			if err := s.use(ctx, by, st.Nonce, hashOf(string(signed))); err != nil {
				return domain.Sender{}, err
			}
			if err := s.limit(ctx, by); err != nil {
				return domain.Sender{}, err
			}
			spent = true
		}
		// Of two at once the ledger takes one, and the other finds it in the next round.
		if err := s.append(ctx, by, s.enrolment(by, sort, signed, st)); err != nil && !errors.Is(err, errThere) {
			return domain.Sender{}, err
		}
	}
	return domain.Sender{}, ledger.ErrUnavailable
}

func (s *Service) enrolment(by caller, sort string, signed []byte, st domain.Statement) entries {
	id, approve := ids.New("snd"), s.AutoApprove()
	return func(refs []string) ([]record.Value, error) {
		out := []record.Value{entry(actEnrolled, id, st.DeviceID, by.by(refs), text("owner", refs[0]), text("sort", sort),
			keysField(st.Keys), statementField(signed))}
		if approve {
			out = append(out, entry(actApproved, id, st.DeviceID, record.ObjectValue(text("kind", "system")), text("class", domain.DefaultClass)))
		}
		return out, nil
	}
}

func statementField(signed []byte) record.Member {
	return text("statement", base64.StdEncoding.EncodeToString(signed))
}

// keysField gives the public keys of a statement in full.
func keysField(of []domain.SenderKey) record.Member {
	var keys []record.Value
	for _, k := range of {
		keys = append(keys, record.ObjectValue(text("alg", k.Alg), text("key_id", k.ID), text("public_key", base64.StdEncoding.EncodeToString(k.Public))))
	}
	return record.Field("keys", record.ArrayValue(keys...))
}

func (s *Service) append(ctx context.Context, by caller, of entries) error {
	_, err := s.appended(ctx, by, of)
	return err
}

func (s *Service) appended(ctx context.Context, by caller, of entries) (*ledger.Receipt, error) {
	ctx, cancel := context.WithTimeout(ctx, actFor)
	defer cancel()
	return s.People.Append(ctx, by.people(), of)
}

// Own gives a sender of the caller by its device id.
func (s *Service) Own(ctx context.Context, by caller, device string) (domain.Sender, error) {
	now, err := s.current(ctx)
	if err != nil {
		return domain.Sender{}, err
	}
	is, ok := now.device(device)
	if !ok {
		return domain.Sender{}, errs.New("sender_not_found")
	}
	if ok, err = s.mine(ctx, by, is); err != nil {
		return domain.Sender{}, err
	}
	if !ok {
		return domain.Sender{}, errs.New("sender_not_found")
	}
	return is, nil
}

// change writes the entries that next gives for a sender as it is now. next gives none when there is nothing left to do,
// so an act that is sent again writes nothing. dropped is called when the ledger refused the entries: none of them is in it.
func (s *Service) change(ctx context.Context, by caller, id string, dropped func(),
	next func(now state, is domain.Sender) (entries, error)) (domain.Sender, error) {
	for range tries {
		now, err := s.current(ctx)
		if err != nil {
			return domain.Sender{}, err
		}
		is, ok := now.senders[id]
		if !ok {
			return domain.Sender{}, errs.New("sender_not_found")
		}
		of, err := next(now, is)
		if err != nil || of == nil {
			return is, err
		}
		// Another act came in between, and the next round looks at what it left.
		err = s.append(ctx, by, of)
		if errors.Is(err, ledger.ErrDropped) {
			dropped()
		}
		if err != nil && !errors.Is(err, errMoved) {
			return domain.Sender{}, err
		}
	}
	return domain.Sender{}, errs.New("version_conflict")
}

// Approve lets a sender send, and links an older sender to it. class may be empty.
func (s *Service) Approve(ctx context.Context, by caller, id, class, previous string) (domain.Sender, error) {
	return s.change(ctx, by, id, func() {}, func(now state, is domain.Sender) (entries, error) {
		if is.State == domain.SenderRetired {
			return nil, errs.New("sender_retired")
		}
		approve := is.State == domain.SenderPending
		link := previous != "" && previous != is.Previous
		if older, ok := now.senders[previous]; link && (!ok || older.Block >= is.Block) {
			return nil, httpx.Invalid("previous")
		}
		// An approval is not the way to another class or another link.
		if (!approve && class != "" && class != is.Class) || (link && is.Previous != "") {
			return nil, errs.New("version_conflict")
		}
		if !approve && !link {
			return nil, nil
		}
		if class == "" {
			class = domain.DefaultClass
		}
		if approve && class != domain.DefaultClass {
			if err := s.Rules.Ready(ctx); err != nil {
				return nil, err
			}
			if class == domain.ActsClass {
				return nil, errs.New("class_built_in")
			}
			if !s.Rules.view().counts(class, s.Clock.Now().UnixMicro()) {
				return nil, errs.New("class_not_found")
			}
		}
		return func(refs []string) (out []record.Value, _ error) {
			if approve {
				out = append(out, entry(actApproved, is.ID, is.DeviceID, by.by(refs), text("class", class)))
			}
			if link {
				out = append(out, entry(actLinked, is.ID, is.DeviceID, by.by(refs), text("previous", previous)))
			}
			return out, nil
		}, nil
	})
}

// Retire ends a sender for good. The reason is kept beside the ledger, and its hash is in the entry.
func (s *Service) Retire(ctx context.Context, by caller, id, reason string) (domain.Sender, error) {
	var kept note.Note
	named := false
	is, err := s.change(ctx, by, id, func() { named = false }, func(_ state, is domain.Sender) (entries, error) {
		if is.State == domain.SenderRetired {
			return nil, nil
		}
		return func(refs []string) ([]record.Value, error) {
			if kept.ID == "" {
				var err error
				// The author is who acts.
				author := "system"
				if !by.system {
					author = refs[len(refs)-1]
				}
				if kept, err = s.Notes.Put(ctx, author, reason); err != nil {
					return nil, err
				}
			}
			named = true
			return []record.Value{entry(actRetired, is.ID, is.DeviceID, by.by(refs), text("said", kept.Said), text("note", kept.ID))}, nil
		}, nil
	})
	// A note may go only when no entry can name it: none was sent, or the ledger refused it.
	if kept.ID != "" && !named {
		if err := s.Notes.Drop(context.WithoutCancel(ctx), kept); err != nil {
			logx.Event(ctx, "senders.note_left")
		}
	}
	return is, err
}
