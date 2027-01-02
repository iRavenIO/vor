package ingest

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/vor/internal/ledger"
)

func init() {
	errs.Register("receipt_keys_closed", 503, "The receipt keys cannot be opened, so nothing is taken. When they are gone for good, the owner begins with new ones.")
	errs.Register("receipt_keys_open", 409, "The receipt keys can be opened, so they are not lost.")
	errs.Register("receipt_keys_changed", 409, "Other new receipt keys came first.")
}

const (
	// keysFor is how long new keys may take. It goes on when the caller has left.
	keysFor = 2 * time.Minute
	// keysEvent is told once for each new pair.
	keysEvent = "odin.vor.ledger.keys_changed"
)

// Renewer begins an epoch with new receipt keys. *ledger.Ledger is one.
type Renewer interface {
	Renew(ctx context.Context, reason string, by record.Value, also ...record.Value) (*ledger.Block, error)
}

// RenewKeys replaces the receipt keys: by routine, because they were stolen, or because they are lost.
func (s *Service) RenewKeys(ctx context.Context, by caller, reason string) (*ledger.Block, error) {
	if !slices.Contains([]string{ledger.Changed, ledger.Stolen, ledger.Lost}, reason) {
		return nil, httpx.Invalid("reason")
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), keysFor)
	defer cancel()
	// With lost keys no block can be written before this one, so the entry that says who the owner is stands beside the act.
	refs, who, err := s.introduced(ctx, by)
	if err != nil {
		return nil, err
	}
	b, err := s.Renewer.Renew(ctx, reason, by.by(refs), who...)
	switch {
	case errors.Is(err, ledger.ErrKeysOpen):
		return nil, errs.New("receipt_keys_open")
	case errors.Is(err, ledger.ErrKeysNew):
		return nil, errs.New("receipt_keys_changed")
	case err != nil:
		return nil, err
	}
	if err := s.Registry.o.Events.PublishAs(ctx, keysEvent, b.Hash.String(), queue.Actor{}, map[string]any{"epoch": b.Epoch, "block": b.N,
		"reason": reason}); err != nil {
		logx.Event(ctx, "ledger.keys_not_told", logx.ErrorKind("queue"))
	}
	return b, nil
}

// introduced gives the references of who acts, with the entries that say who each one is.
func (s *Service) introduced(ctx context.Context, by caller) (refs []string, who []record.Value, err error) {
	for _, p := range by.people() {
		ref, entry, err := s.Introduced.Introduce(ctx, p)
		if err != nil {
			return nil, nil, err
		}
		refs, who = append(refs, ref), append(who, entry)
	}
	return refs, who, nil
}
