package ingest

import (
	"slices"
	"strings"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

// Replay follows the senders, the classes and the holds through the blocks, from the first on.
type Replay struct {
	senders state
	rules   rules
}

// NewReplay begins before the first block.
func NewReplay() *Replay { return &Replay{senders: newState(), rules: newRules()} }

// Take takes the next block. An error says that an entry does not fit the ones before it.
func (r *Replay) Take(b *ledger.Block) error {
	for place, e := range b.Entries {
		if !e.Known() {
			continue
		}
		if e.Kind == ledger.KindSender {
			if _, err := r.senders.fold(e, b.N); err != nil {
				return err
			}
		}
		if err := r.rules.fold(e, b.N, place, b.At); err != nil {
			return err
		}
	}
	return nil
}

// Rules gives the classes and the holds that stand now, in the form that is hashed, and their digest: the member state.
func (r *Replay) Rules() (classes, holds []record.Value, state string) {
	classes, holds = r.rules.lists()
	return classes, holds, r.rules.digest()
}

// Listed gives the senders as they are now, in the form that is hashed, and their digest: the member senders of a header.
func (r *Replay) Listed() ([]record.Value, record.Hash, error) {
	sum, err := r.senders.digest()
	return r.senders.list(), sum, err
}

// Senders gives the senders as they are now, by device id.
func (r *Replay) Senders() []domain.Sender {
	return slices.SortedFunc(slices.Values(r.senders.sorted(nil)), func(a, b domain.Sender) int { return strings.Compare(a.DeviceID, b.DeviceID) })
}
