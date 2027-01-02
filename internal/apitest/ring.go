package apitest

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
)

// Ring holds the receipt keys of a ledger in memory, as the table and the key service hold them together.
type Ring struct {
	t     testing.TB
	mu    sync.Mutex
	pairs map[int64]*ringPair
	next  byte
	// closed says for each epoch why its pair does not open.
	closed map[int64]error
}

type ringPair struct {
	signers []record.Signer
	from    int64
}

// NewRing gives a ring with the pair of epoch 1. The pairs after it come from the seeds from next on.
func NewRing(t testing.TB, first []record.Signer, next byte) *Ring {
	return &Ring{t: t, next: next, pairs: map[int64]*ringPair{1: {first, 1}}, closed: map[int64]error{}}
}

// Close makes the pair of an epoch one that does not open, for that reason. Nil opens it again.
func (r *Ring) Close(epoch int64, why error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed[epoch] = why
}

// at gives the epoch whose pair an epoch has: its own one, or else the newest in force before it.
func (r *Ring) at(epoch int64) int64 {
	if r.pairs[epoch] != nil {
		return epoch
	}
	return r.inForce(epoch)
}

func (r *Ring) inForce(before int64) (out int64) {
	for epoch, p := range r.pairs {
		if epoch < before && p.from > 0 {
			out = max(out, epoch)
		}
	}
	return out
}

// Newest gives the highest epoch that has a pair.
func (r *Ring) Newest(context.Context) (out int64, _ error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for epoch := range r.pairs {
		out = max(out, epoch)
	}
	return out, nil
}

// Open gives the pair that signs the blocks of an epoch.
func (r *Ring) Open(_ context.Context, epoch int64) ([]record.Signer, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	epoch = r.at(epoch)
	if err := r.closed[epoch]; err != nil {
		return nil, err
	}
	require.NotNil(r.t, r.pairs[epoch])
	return r.pairs[epoch].signers, nil
}

// Make gives a new pair, or the one that waits.
func (r *Ring) Make(_ context.Context, epoch int64) (int64, []record.Signer, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for r.closed[epoch] != nil {
		epoch++
	}
	if r.pairs[epoch] == nil {
		r.pairs[epoch] = &ringPair{signers: SignersOf(r.t, r.next)}
		r.next += 2
	}
	return epoch, r.pairs[epoch].signers, nil
}

// InForce tells whether the pair of an epoch is in force.
func (r *Ring) InForce(_ context.Context, epoch int64) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.pairs[epoch] != nil && r.pairs[epoch].from > 0, nil
}

// Begun puts the pair of an epoch in force.
func (r *Ring) Begun(_ context.Context, epoch, n int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if p := r.pairs[epoch]; p != nil && p.from == 0 {
		p.from = n
	}
	return nil
}

func (r *Ring) public(epoch int64) record.Keys {
	var keys []record.PublicKey
	if p := r.pairs[epoch]; p != nil {
		for _, s := range p.signers {
			keys = append(keys, s.Public())
		}
	}
	return record.KeysOf(keys...)
}

// Keys gives the public keys of an epoch.
func (r *Ring) Keys(_ context.Context, epoch int64) (record.Keys, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.public(r.at(epoch)), nil
}

// Before gives the public keys that were in force before an epoch.
func (r *Ring) Before(_ context.Context, epoch int64) (record.Keys, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.public(r.inForce(epoch)), nil
}
