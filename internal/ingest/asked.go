package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/persons"
	"github.com/iRavenIO/vor/internal/segment"
)

const (
	// askedFor is how long a deletion waits for a second person.
	askedFor     = 7 * 24 * time.Hour
	askedSealKey = "odin-vor-notes"
)

func init() {
	errs.Register("same_person", 409, "Another member than the one who asked must confirm it.")
	errs.Register("member_needed", 403, "Two members are needed. A key that acts for no member is not one.")
	errs.Register("deletion_not_found", 404, "No such deletion waits for a second person.")
}

// AskedRows are the table of the deletions that wait. *store.Asked is one.
type AskedRows interface {
	Add(ctx context.Context, is domain.Asked) error
	Get(ctx context.Context, id string) (domain.Asked, bool, error)
	Of(ctx context.Context, sender, stream string) (domain.Asked, bool, error)
	End(ctx context.Context, sender, stream string) error
	Sweep(ctx context.Context) error
}

// Asking keeps what one person asked for until a second one confirms it. All its members are needed.
type Asking struct {
	Rows   AskedRows
	Sealer Sealer
	Tenant string
	// Two tells whether a deletion needs a second person.
	Two func() bool
}

// wish is what is sealed: who asked, and why.
type wish struct {
	Member persons.Person  `json:"member"`
	Key    *persons.Person `json:"key,omitempty"`
	Reason string          `json:"reason"`
	Change *wanted         `json:"change,omitempty"`
	// Erase is the reference of a person who is to be erased, and Policy says that the floors which the organisation chose
	// itself end for it.
	Erase  string `json:"erase,omitempty"`
	Policy bool   `json:"policy,omitempty"`
}

// wanted is a change of a class, or the move of a sender to another one.
type wanted struct {
	Class  *ClassAsked `json:"class,omitempty"`
	Sender string      `json:"sender,omitempty"`
	To     string      `json:"to,omitempty"`
}

// A wish for a change stands in the table where one for a deletion has its stream. No stream has such an id, and the row
// names no sender.
const (
	askedClass = "class/"
	askedMove  = "move/"
)

// errNotAsked says that nothing waits under an id.
var errNotAsked = errors.New("nothing waits under this id")

// first is who asked, with who confirms it.
func (w wish) first(second *caller) caller {
	return caller{owner: w.Member, key: w.Key, forUser: w.Key != nil, second: second}
}

func (a *Asking) place(id string) string { return "vor_asked/" + a.Tenant + "/vor/" + id }

// member refuses a key that acts for nobody: whoever made it could be both persons.
func (c caller) member() error {
	if c.owner.Kind != persons.KindPerson {
		return errs.New("member_needed")
	}
	return nil
}

// Ask keeps the wish to delete a stream, and writes nothing to the ledger. Of two wishes for one stream the first stays.
// A stream that is deleted already gives its deletion, and then asked has no id.
func (s *Service) Ask(ctx context.Context, by caller, id, stream, reason string) (asked domain.Asked, done Deleted, err error) {
	if err := by.member(); err != nil {
		return asked, done, err
	}
	now, err := s.current(ctx)
	if err != nil {
		return asked, done, err
	}
	is, ok := now.senders[id]
	if !ok {
		return asked, done, errs.New("sender_not_found")
	}
	if stream != segment.Installation && !record.IsRunID(stream) {
		return asked, done, errs.New("stream_not_found")
	}
	h, err := s.history(ctx, is, stream)
	if err != nil {
		return asked, done, err
	}
	switch {
	case h.last() == 0:
		return asked, done, errs.New("stream_not_found")
	case h.ended >= h.last():
		done, err = s.ended(ctx, is, stream)
		return asked, done, err
	}
	asked, err = s.keepWish(ctx, domain.Asked{ID: ids.New("vda"), Sender: is.ID, Device: is.DeviceID, Stream: stream}, wish{Member: by.owner, Key: by.key, Reason: reason})
	return asked, done, err
}

// keepWish seals a wish and writes its row. It gives the wish that waits then, which is an older one where there was one.
func (s *Service) keepWish(ctx context.Context, asked domain.Asked, w wish) (domain.Asked, error) {
	plain, err := json.Marshal(w)
	if err != nil {
		return asked, err
	}
	asked.At = s.Clock.Now()
	asked.Ends = asked.At.Add(askedFor)
	if asked.Sealed, err = s.Asking.Sealer.Seal(ctx, askedSealKey, plain, s.Asking.place(asked.ID)); err != nil {
		return asked, unavailable(err)
	}
	if err := s.Asking.Rows.Add(ctx, asked); err != nil {
		return asked, unavailable(err)
	}
	is, ok, err := s.Asking.Rows.Of(ctx, asked.Sender, asked.Stream)
	if err != nil {
		return asked, unavailable(err)
	}
	if !ok {
		return asked, errs.New("version_conflict") // it was confirmed in between
	}
	return is, nil
}

// askChange keeps the wish for a change. Another wish for the same class or sender is not taken for this one.
func (s *Service) askChange(ctx context.Context, by caller, of string, c wanted) (domain.Asked, error) {
	if err := by.member(); err != nil {
		return domain.Asked{}, err
	}
	asked := domain.Asked{ID: ids.New("vac"), Stream: of}
	is, err := s.keepWish(ctx, asked, wish{Member: by.owner, Key: by.key, Change: &c})
	if err == nil && is.ID != asked.ID {
		return domain.Asked{}, errs.New("change_pending")
	}
	return is, err
}

// unaskedChange ends the wish for a change, and tells whether there was one.
func (s *Service) unaskedChange(ctx context.Context, of string) (bool, error) {
	_, there, err := s.Asking.Rows.Of(ctx, "", of)
	if err == nil && there {
		err = s.Asking.Rows.End(ctx, "", of)
	}
	if err != nil {
		return false, unavailable(err)
	}
	return there, nil
}

// second opens what another member asked for.
func (s *Service) second(ctx context.Context, by caller, id string) (said wish, asked domain.Asked, err error) {
	if err := by.member(); err != nil {
		return said, asked, err
	}
	asked, ok, err := s.Asking.Rows.Get(ctx, id)
	if err != nil {
		return said, asked, unavailable(err)
	}
	if !ok {
		return said, asked, errNotAsked
	}
	plain, err := s.Asking.Sealer.Open(ctx, askedSealKey, asked.Sealed, s.Asking.place(asked.ID))
	if err != nil {
		return said, asked, unavailable(err)
	}
	if err := json.Unmarshal(plain, &said); err != nil {
		return said, asked, err
	}
	if said.Member.ID == by.owner.ID {
		return said, asked, errs.New("same_person")
	}
	return said, asked, nil
}

// Confirm carries out a deletion that another member asked for. The tombstone names both.
func (s *Service) Confirm(ctx context.Context, by caller, id string) (Deleted, error) {
	said, asked, err := s.second(ctx, by, id)
	if errors.Is(err, errNotAsked) || (err == nil && (said.Change != nil || said.Erase != "")) {
		err = errs.New("deletion_not_found")
	}
	if err != nil {
		return Deleted{}, err
	}
	return s.Delete(ctx, said.first(&by), asked.Sender, asked.Stream, said.Reason)
}

// unasked ends the wish for what is done. What stays ends by its age.
func (s *Service) unasked(ctx context.Context, sender, stream string) {
	if err := s.Asking.Rows.End(context.WithoutCancel(ctx), sender, stream); err != nil {
		logx.Event(ctx, "deletions.asked_left")
	}
}
