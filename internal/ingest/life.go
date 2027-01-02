package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/persons"
)

const (
	// SilentAlert is raised while a sender that may send has sent nothing for vor.senders.silent_days.
	SilentAlert = "vor.sender.silent"
	// UserDeleted is what Heimdall tells when a user is gone.
	UserDeleted = "odin.heimdall.user.deleted"

	// heardEvery is how often it is noted for a sender that it was heard.
	heardEvery = time.Hour
	// ownerGone is the reason in the note of a sender that was retired with its owner.
	ownerGone = "The user who enrolled this sender was deleted."
)

// ChangeKeys gives a sender of the caller other keys, on a statement that the old and the new ones signed. The same
// statement again changes nothing and gets the same answer.
func (s *Service) ChangeKeys(ctx context.Context, by caller, device string, signed []byte) (domain.Sender, error) {
	own, err := s.Own(ctx, by, device)
	if err != nil {
		return domain.Sender{}, err
	}
	spent := false
	return s.change(ctx, by, own.ID, func() {}, func(_ state, is domain.Sender) (entries, error) {
		switch is.State {
		case domain.SenderRetired:
			return nil, errs.New("sender_retired")
		case domain.SenderPending:
			return nil, errs.New("sender_pending")
		}
		if pairs := is.Pairs(); len(pairs) > 1 {
			if st, err := domain.ReadKeyChange(signed, pairs[len(pairs)-2]); err == nil && st.DeviceID == device && st.Audience == s.Origin &&
				slices.Equal(st.KeyIDs(), is.KeyIDs()) {
				return nil, nil
			}
		}
		st, err := domain.ReadKeyChange(signed, is.Keys)
		if err != nil || st.DeviceID != device || st.Audience != s.Origin ||
			slices.ContainsFunc(is.Past, func(k domain.SenderKey) bool { return slices.Contains(st.KeyIDs(), k.ID) }) {
			return nil, errs.New("statement_refused")
		}
		if !spent {
			if err := s.use(ctx, by, st.Nonce, hashOf(string(signed))); err != nil {
				return nil, err
			}
			if err := s.limit(ctx, by); err != nil {
				return nil, err
			}
			spent = true
		}
		return func(refs []string) ([]record.Value, error) {
			return []record.Value{entry(actKeysChanged, is.ID, is.DeviceID, by.by(refs), keysField(st.Keys), statementField(signed))}, nil
		}, nil
	})
}

// OwnerGone does what follows when a user was deleted: the senders of that user are retired, and their labels go. The
// records stay. The same event twice has the effect of once.
func (s *Service) OwnerGone(ctx context.Context, m queue.Message) error {
	var data struct {
		User string `json:"user"`
	}
	if err := json.Unmarshal(m.Data, &data); err != nil || !ids.Valid(data.User, "usr") {
		logx.Event(ctx, "senders.event_not_read", logx.ErrorKind("form"))
		return nil // it would never read better
	}
	refs, err := s.People.Find(ctx, persons.Person{ID: data.User, Kind: persons.KindPerson})
	if err != nil {
		return err
	}
	now, err := s.current(ctx)
	if err != nil {
		return err
	}
	var theirs []string
	for _, is := range now.sorted(nil) {
		if !slices.Contains(refs, is.Owner) {
			continue
		}
		theirs = append(theirs, is.ID)
		if is.State != domain.SenderRetired {
			if _, err := s.Retire(ctx, caller{system: true}, is.ID, ownerGone); err != nil {
				return err
			}
		}
	}
	return s.Labels.Unlabel(ctx, theirs...)
}

// HeardRows keep when each sender was heard last, in milliseconds. *store.Senders is one.
type HeardRows interface {
	Heard(ctx context.Context) (map[string]int64, error)
	Hear(ctx context.Context, at int64, ids ...string) error
}

// Silence tells of the senders that may send and do not. That is no fault of theirs, and nothing else comes of it.
type Silence struct {
	Rows     HeardRows
	Registry *Registry
	Clock    clock.Clock
	// Days is how long a sender may be silent.
	Days func() int64

	noted sync.Map
	alarm alarm
}

// Heard notes that a batch of a sender was taken. A note that fails is made with the next batch.
func (s *Silence) Heard(ctx context.Context, id string) {
	now := s.Clock.Now()
	if last, ok := s.noted.Load(id); ok && now.Sub(last.(time.Time)) < heardEvery {
		return
	}
	if err := s.Rows.Hear(ctx, now.UnixMilli(), id); err != nil {
		logx.Event(ctx, "senders.heard_not_noted", logx.ErrorKind("store"))
		return
	}
	s.noted.Store(id, now)
}

// Check raises the alert or clears it. The time of a sender that was never heard begins with the first check that sees it
// approved.
func (s *Silence) Check(ctx context.Context) error {
	now, err := s.Registry.view()
	if errors.Is(err, errNotReady) || errors.Is(err, ledger.ErrBehind) {
		return nil
	}
	if err != nil {
		return err
	}
	heard, err := s.Rows.Heard(ctx)
	if err != nil {
		return unavailable(err)
	}
	at := s.Clock.Now()
	var fresh, silent []string
	count := 0
	for _, is := range now.sorted(nil) {
		if is.State != domain.SenderActive && is.State != domain.SenderForked {
			continue
		}
		last, ok := heard[is.ID]
		if !ok {
			fresh = append(fresh, is.ID)
			continue
		}
		if at.Sub(time.UnixMilli(last)) >= time.Duration(s.Days())*24*time.Hour {
			if count++; len(silent) < most {
				silent = append(silent, is.ID)
			}
		}
	}
	if len(fresh) > 0 {
		if err := s.Rows.Hear(ctx, at.UnixMilli(), fresh...); err != nil {
			return unavailable(err)
		}
	}
	s.alarm.key = SilentAlert
	if count == 0 {
		return s.alarm.set(ctx, s.Registry.o, nil)
	}
	return s.alarm.set(ctx, s.Registry.o, map[string]any{"senders": silent, "count": count})
}

// Run checks each minute until ctx ends.
func (s *Silence) Run(ctx context.Context) {
	tick := time.NewTicker(checkEvery)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		if err := s.Check(ctx); err != nil && ctx.Err() == nil {
			logx.Event(ctx, "senders.silence_not_checked")
		}
	}
}
