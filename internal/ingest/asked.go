package ingest

import (
	"context"
	"encoding/json"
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
	plain, err := json.Marshal(wish{Member: by.owner, Key: by.key, Reason: reason})
	if err != nil {
		return asked, done, err
	}
	at := s.Clock.Now()
	asked = domain.Asked{ID: ids.New("vda"), Sender: is.ID, Device: is.DeviceID, Stream: stream, At: at, Ends: at.Add(askedFor)}
	if asked.Sealed, err = s.Asking.Sealer.Seal(ctx, askedSealKey, plain, s.Asking.place(asked.ID)); err != nil {
		return asked, done, unavailable(err)
	}
	if err := s.Asking.Rows.Add(ctx, asked); err != nil {
		return asked, done, unavailable(err)
	}
	asked, ok, err = s.Asking.Rows.Of(ctx, is.ID, stream)
	if err != nil {
		return asked, done, unavailable(err)
	}
	if !ok {
		return asked, done, errs.New("version_conflict") // it was confirmed in between
	}
	return asked, done, nil
}

// Confirm carries out a deletion that another member asked for. The tombstone names both.
func (s *Service) Confirm(ctx context.Context, by caller, id string) (Deleted, error) {
	if err := by.member(); err != nil {
		return Deleted{}, err
	}
	asked, ok, err := s.Asking.Rows.Get(ctx, id)
	if err != nil {
		return Deleted{}, unavailable(err)
	}
	if !ok {
		return Deleted{}, errs.New("deletion_not_found")
	}
	plain, err := s.Asking.Sealer.Open(ctx, askedSealKey, asked.Sealed, s.Asking.place(asked.ID))
	if err != nil {
		return Deleted{}, unavailable(err)
	}
	var said wish
	if err := json.Unmarshal(plain, &said); err != nil {
		return Deleted{}, err
	}
	if said.Member.ID == by.owner.ID {
		return Deleted{}, errs.New("same_person")
	}
	first := caller{owner: said.Member, key: said.Key, forUser: said.Key != nil, second: &by}
	return s.Delete(ctx, first, asked.Sender, asked.Stream, said.Reason)
}

// unasked ends the wish for a stream that is deleted. What stays ends by its age.
func (s *Service) unasked(ctx context.Context, sender, stream string) {
	if err := s.Asking.Rows.End(context.WithoutCancel(ctx), sender, stream); err != nil {
		logx.Event(ctx, "deletions.asked_left")
	}
}
