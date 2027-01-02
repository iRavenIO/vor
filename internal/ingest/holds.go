package ingest

import (
	"context"
	"errors"
	"slices"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/note"
)

func init() {
	errs.Register("hold_not_found", 404, "No such hold stands.")
	errs.Register("person_not_found", 404, "There is no such person, or no sender belongs to them.")
}

// HoldAsked is what a hold is to cover: a stream of a sender, a sender, the senders of a person, or everything.
type HoldAsked struct {
	Scope  string `json:"scope"`
	Sender string `json:"sender"`
	Stream string `json:"stream"`
	Ref    string `json:"ref"`
	Reason string `json:"reason"`
}

// check refuses a member that the scope does not need, so that nobody takes a hold for narrower or wider than it is.
func (h HoldAsked) check() error {
	needs := map[string][3]bool{domain.HoldStream: {true, true, false}, domain.HoldSender: {true, false, false},
		domain.HoldPerson: {false, false, true}, domain.HoldTenant: {}}
	need, ok := needs[h.Scope]
	switch {
	case !ok:
		return httpx.Invalid("scope")
	case need[0] != (h.Sender != ""):
		return httpx.Invalid("sender")
	case need[1] != (h.Stream != ""):
		return httpx.Invalid("stream")
	case need[2] != (h.Ref != "") || (need[2] && !ids.Valid(h.Ref, "vp")):
		return httpx.Invalid("ref")
	case note.Check(h.Reason) != nil:
		return httpx.Invalid("reason")
	}
	return nil
}

// Hold sets a hold. Until its release nothing in its scope is deleted, whoever asks.
func (s *Service) Hold(ctx context.Context, by caller, asked HoldAsked) (domain.Hold, error) {
	if err := asked.check(); err != nil {
		return domain.Hold{}, err
	}
	out := domain.Hold{ID: ids.New("vh"), Scope: asked.Scope, Stream: asked.Stream, Ref: asked.Ref}
	n, err := s.rule(ctx, by, asked.Reason, func(now state) ([]record.Member, error) {
		members := []record.Member{text("kind", ledger.KindHold), text("id", out.ID), text("scope", out.Scope)}
		if asked.Sender != "" {
			is, ok := now.senders[asked.Sender]
			if !ok {
				return nil, errs.New("sender_not_found")
			}
			out.Device = is.DeviceID
			members = append(members, text("device_id", is.DeviceID))
			if asked.Stream != "" {
				if h, err := s.history(ctx, is, asked.Stream); err != nil {
					return nil, err
				} else if h.last() == 0 {
					return nil, errs.New("stream_not_found")
				}
				members = append(members, text("stream", asked.Stream))
			}
		}
		if asked.Ref != "" {
			if !now.owns(asked.Ref) {
				return nil, errs.New("person_not_found")
			}
			members = append(members, text("ref", asked.Ref))
		}
		return members, nil
	})
	out.Block = n
	return out, err
}

// Release ends a hold.
func (s *Service) Release(ctx context.Context, by caller, id, reason string) (domain.Release, error) {
	n, err := s.rule(ctx, by, reason, func(state) ([]record.Member, error) {
		if !s.Rules.stands(id) {
			return nil, errs.New("hold_not_found")
		}
		return []record.Member{text("kind", ledger.KindRelease), text("hold", id)}, nil
	})
	return domain.Release{Hold: id, Block: n}, err
}

// owns tells whether a reference is that of the owner of a sender.
func (s state) owns(ref string) bool {
	for _, is := range s.senders {
		if is.Owner == ref {
			return true
		}
	}
	return false
}

// rule writes an entry that changes what a deletion is judged by, with the state after it, and with the reason beside the
// chain where there is one. It gives the block, or 0 when members gives none because nothing is to be written. members are asked for again when another such entry came in between.
func (s *Service) rule(ctx context.Context, by caller, reason string, members func(now state) ([]record.Member, error)) (int64, error) {
	var kept note.Note
	named := false
	defer func() {
		// A note may go only when no entry can name it: none was sent, or the ledger refused it.
		if kept.ID != "" && !named {
			if err := s.Notes.Drop(context.WithoutCancel(ctx), kept); err != nil {
				logx.Event(ctx, "holds.note_left")
			}
		}
	}()
	for range tries + 1 {
		now, err := s.current(ctx)
		if err != nil {
			return 0, err
		}
		if err := s.Rules.Ready(ctx); err != nil {
			return 0, err
		}
		of, err := members(now)
		if err != nil || of == nil {
			return 0, err
		}
		receipt, err := s.appended(ctx, by, func(refs []string) ([]record.Value, error) {
			if kept.ID == "" && reason != "" {
				var err error
				if kept, err = s.Notes.Put(ctx, by.author(refs), reason); err != nil {
					return nil, err
				}
			}
			members := append(slices.Clip(of), record.Field("by", by.by(refs)))
			if kept.ID != "" {
				members = append(members, text("said", kept.Said), text("note", kept.ID))
			}
			v, err := s.Rules.withState(append(members, by.confirmed(refs)...)...)
			named = named || err == nil
			return []record.Value{v}, err
		})
		if err == nil {
			// The list shows it at once. When that fails, the next look at the tables does it.
			if err := s.Rules.Keep(ctx); err != nil {
				logx.Event(ctx, "holds.tables_late")
			}
			return receipt.Block, nil
		}
		if errors.Is(err, ledger.ErrDropped) {
			named = false
		}
		if !errors.Is(err, errMoved) {
			return 0, err
		}
	}
	return 0, errs.New("version_conflict")
}
