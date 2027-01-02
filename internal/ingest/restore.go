package ingest

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/note"
	"github.com/iRavenIO/vor/internal/persons"
)

func init() {
	errs.Register("ledger_not_behind", 409, "The object store holds every block that is known. There is no loss to accept.")
	errs.Register("ledger_damaged", 409, "A block is missing below others, or too many objects are no blocks. Only the missing objects can put that right.")
}

const (
	// restoreFor is how long a restore may take. It reads the whole ledger, and goes on when the caller has left.
	restoreFor = 30 * time.Minute
	// restoredEvent is told once for each accepted restore.
	restoredEvent = "odin.vor.ledger.restored"
	// againEvery is the time between two tries of the deletions that a restore gave up.
	againEvery = time.Minute
)

// Accepter accepts that the store is behind. *ledger.Ledger is one.
type Accepter interface {
	Restore(ctx context.Context, by record.Value, also ...record.Value) (*ledger.Restored, error)
}

// Introduced gives a person that the ledger may have lost. *persons.Persons is one.
type Introduced interface {
	Introduce(ctx context.Context, p persons.Person) (ref string, entry record.Value, err error)
}

// Restore accepts that the newest part of the ledger is lost. Afterwards this copy and every other one begin again.
func (s *Service) Restore(ctx context.Context, by caller) (*ledger.Restored, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), restoreFor)
	defer cancel()
	var refs []string
	var who []record.Value
	// The entry that says who the owner is may be among what is lost, so it stands beside the act in any case.
	for _, p := range by.people() {
		ref, entry, err := s.Introduced.Introduce(ctx, p)
		if err != nil {
			return nil, err
		}
		refs, who = append(refs, ref), append(who, entry)
	}
	out, err := s.Accepter.Restore(ctx, by.by(refs), who...)
	switch {
	case errors.Is(err, ledger.ErrWhole):
		return nil, errs.New("ledger_not_behind")
	case errors.Is(err, ledger.ErrCannotPass):
		return nil, errs.New("ledger_damaged")
	case err != nil:
		return nil, err
	}
	if err := s.Registry.o.Events.PublishAs(ctx, restoredEvent, out.Hash.String(), queue.Actor{}, map[string]any{"epoch": out.Epoch, "block": out.N,
		"behind": len(out.Behind), "skipped": len(out.Skipped())}); err != nil {
		logx.Event(ctx, "ledger.restore_not_told", logx.ErrorKind("queue"))
	}
	return out, nil
}

// AgainRows are the deletions that a restore gave up. *store.Restores is one.
type AgainRows interface {
	Again(ctx context.Context) ([]domain.Deletion, error)
	Done(ctx context.Context, device, stream string) error
}

// Again carries out again what a restore gave up: the older copy of the store has the data keys of streams that were
// deleted since. Until each was tried once no batch is taken and no head is told.
type Again struct {
	Rows AgainRows
	// End writes a new tombstone. *Service has it.
	End func(ctx context.Context, row domain.Deletion) error

	tried atomic.Bool
}

// Ready is true once every deletion was tried.
func (a *Again) Ready() bool { return a == nil || a.tried.Load() }

// Keep tries every deletion that is left, and tells how many are left after it.
func (a *Again) Keep(ctx context.Context) (left int, err error) {
	rows, err := a.Rows.Again(ctx)
	if err != nil {
		return 0, unavailable(err)
	}
	for _, row := range rows {
		err := a.End(ctx, row)
		switch {
		case err == nil:
			if err := a.Rows.Done(ctx, row.Device, row.Stream); err != nil {
				return 0, unavailable(err)
			}
			continue
		case errs.Is(err, "stream_not_found"), errs.Is(err, "sender_not_found"):
			// The older copy has nothing of it. The sender may still send it again: then it is ended.
		case errs.Is(err, "held"), errs.Is(err, "retained"):
			// A hold or a class that had ended stands again. The owner decides, and until then the stream stays.
			logx.Event(ctx, "deletions.again_refused")
		default:
			return 0, err
		}
		left++
	}
	a.tried.Store(true)
	return left, nil
}

// Run tries until nothing is left, or ctx ends.
func (a *Again) Run(ctx context.Context) {
	for {
		left, err := a.Keep(ctx)
		if err == nil && left == 0 {
			return
		}
		wait := againEvery
		if err != nil {
			if ctx.Err() == nil {
				logx.Event(ctx, "deletions.not_again")
			}
			if !a.Ready() {
				wait = time.Second
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// EndAgain writes the tombstone of a deletion that a restore gave up, on the word of who accepted the restore. The reason
// is the one of the first time. Its text may be gone with the rest, and its hash stays.
func (s *Service) EndAgain(ctx context.Context, row domain.Deletion) error {
	now, err := s.current(ctx)
	if err != nil {
		return err
	}
	is, ok := now.device(row.Device)
	if !ok {
		return errs.New("sender_not_found")
	}
	through := int64(0)
	if row.Cause == domain.CauseRetention {
		h, err := s.history(ctx, is, row.Stream)
		if err != nil {
			return err
		}
		// The end by age can have left later records.
		if h.last() > row.Last {
			through = row.Last
		}
	}
	_, err = s.tombstone(ctx, caller{ref: row.By, system: row.By == ""}, is.ID, row.Stream, through, row.Cause, func([]string) (note.Note, error) {
		return note.Note{ID: row.Note, Said: row.Said}, nil
	}, func() {})
	return err
}
