package app

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"errors"
	"fmt"
	"net/http"
	"slices"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/sealer"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

// sealKey is the key of the key service that seals the private parts of the receipt keys.
const sealKey = "odin-vor-receipt"

// algorithms are those of a pair of receipt keys. A block carries a signature of each.
var algorithms = []string{record.AlgMLDSA87, record.AlgECDSAP384}

var errNoKeys = errors.New("there are no receipt keys; run: vor migrate")

// place is where a private part belongs, in the ledger of that tenant. It is sealed with it, so that it opens nowhere else.
func place(tenant string, k domain.ReceiptKey) string {
	return fmt.Sprintf("vor_receipt_key/%s/%d/%s/sealed_private", tenant, k.Epoch, k.Alg)
}

// newPrivate makes a private key in the form that record.NewSigner reads: the seed of ML-DSA-87, or the number of P-384.
func newPrivate(alg string) ([]byte, error) {
	if alg == record.AlgMLDSA87 {
		seed := make([]byte, 32)
		_, _ = rand.Read(seed) // never fails
		return seed, nil
	}
	key, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		return nil, err
	}
	return key.Bytes()
}

// pairs are the receipt keys in the table, with the key service that opens them.
type pairs struct{ p *program }

// firstKeys makes the pair of the first epoch when there is no key at all. Of several runs at once one pair stays.
func (p *program) firstKeys(ctx context.Context) error {
	have, err := p.keys.All(ctx)
	if err != nil || len(have) > 0 {
		return err
	}
	if _, err := p.newPair(ctx, 1, 1); err != nil {
		return err
	}
	logx.Event(ctx, "receipt_keys.made", logx.Count(len(algorithms)))
	return nil
}

// newPair makes the pair of an epoch and stores it. Of several at once one stays, and that one is given. It is what stands in
// the table that is opened: what was stored must open before anything is signed with it.
func (p *program) newPair(ctx context.Context, epoch, from int64) ([]record.Signer, error) {
	var made []domain.ReceiptKey
	for _, alg := range algorithms {
		k, err := p.newKey(ctx, alg, epoch, from)
		if err != nil {
			return nil, err
		}
		made = append(made, k)
	}
	if err := p.keys.Add(ctx, made...); err != nil {
		return nil, err
	}
	all, err := p.keys.All(ctx)
	if err != nil {
		return nil, err
	}
	return p.openPair(ctx, ofEpoch(all, epoch))
}

func (p *program) newKey(ctx context.Context, alg string, epoch, from int64) (domain.ReceiptKey, error) {
	private, err := newPrivate(alg)
	if err != nil {
		return domain.ReceiptKey{}, err
	}
	defer clear(private)
	signer, err := record.NewSigner(alg, private)
	if err != nil {
		return domain.ReceiptKey{}, err
	}
	public := signer.Public()
	k := domain.ReceiptKey{Epoch: epoch, Alg: alg, KeyID: public.ID(), PublicKey: public.Raw(), FromBlock: from}
	k.SealedPrivate, err = p.sealer.Seal(ctx, sealKey, private, place(p.tenant, k))
	return k, err
}

// inForce gives the keys of the newest pair before an epoch that a block began.
func inForce(all []domain.ReceiptKey, before int64) []domain.ReceiptKey {
	newest := int64(0)
	for _, k := range all {
		if k.Epoch < before && k.FromBlock > 0 {
			newest = max(newest, k.Epoch)
		}
	}
	return ofEpoch(all, newest)
}

func ofEpoch(all []domain.ReceiptKey, epoch int64) (out []domain.ReceiptKey) {
	for _, k := range all {
		if k.Epoch == epoch {
			out = append(out, k)
		}
	}
	return out
}

// keysAt gives the keys of an epoch out of all. An accepted restore begins an epoch and makes no keys: its pair is the newest
// one before it that is in force. A pair that no block began counts for its own epoch alone, so that this block can be read.
func keysAt(all []domain.ReceiptKey, epoch int64) []domain.ReceiptKey {
	if own := ofEpoch(all, epoch); len(own) > 0 {
		return own
	}
	return inForce(all, epoch)
}

// openPair gives a pair, ready to sign. An error that says ledger.ErrKeysClosed will not go away by itself.
func (p *program) openPair(ctx context.Context, keys []domain.ReceiptKey) ([]record.Signer, error) {
	var out []record.Signer
	for _, alg := range algorithms {
		i := slices.IndexFunc(keys, func(k domain.ReceiptKey) bool { return k.Alg == alg })
		if i < 0 {
			return nil, fmt.Errorf("%w: the key %s is missing", ledger.ErrKeysClosed, alg)
		}
		k := keys[i]
		private, err := p.sealer.Open(ctx, sealKey, k.SealedPrivate, place(p.tenant, k))
		if errors.Is(err, sealer.ErrOpen) || errors.Is(err, sealer.ErrRefused) {
			return nil, fmt.Errorf("%w: %w", ledger.ErrKeysClosed, err)
		}
		if err != nil {
			return nil, err
		}
		signer, err := record.NewSigner(alg, private)
		clear(private)
		if err != nil || signer.Public().ID() != k.KeyID {
			return nil, fmt.Errorf("%w: the key %s of epoch %d is not the one of its id", ledger.ErrKeysClosed, alg, k.Epoch)
		}
		out = append(out, signer)
	}
	return out, nil
}

// Newest gives the highest epoch that has a pair.
func (s pairs) Newest(ctx context.Context) (int64, error) {
	all, err := s.p.keys.All(ctx)
	if err != nil {
		return 0, err
	}
	if len(all) == 0 {
		return 0, errNoKeys
	}
	return all[len(all)-1].Epoch, nil
}

// Open gives the pair that signs the blocks of an epoch.
func (s pairs) Open(ctx context.Context, epoch int64) ([]record.Signer, error) {
	all, err := s.p.keys.All(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.p.openPair(ctx, keysAt(all, epoch))
	if err != nil {
		logx.Event(ctx, "receipt_keys.not_opened")
	}
	return out, err
}

// Make gives a new pair for an epoch of that number or a higher one. A pair that was made before and that no block began is
// taken again, and passed when it will not open.
func (s pairs) Make(ctx context.Context, epoch int64) (int64, []record.Signer, error) {
	all, err := s.p.keys.All(ctx)
	if err != nil {
		return 0, nil, err
	}
	for ; ; epoch++ {
		there := ofEpoch(all, epoch)
		if len(there) == 0 {
			out, err := s.p.newPair(ctx, epoch, 0)
			return epoch, out, err
		}
		if there[0].FromBlock > 0 {
			return 0, nil, fmt.Errorf("%w: epoch %d began once, and the store does not hold it", ledger.ErrBehind, epoch)
		}
		out, err := s.p.openPair(ctx, there)
		if err == nil || !errors.Is(err, ledger.ErrKeysClosed) {
			return epoch, out, err
		}
	}
}

// InForce tells whether a block was taken that began the epoch of a pair.
func (s pairs) InForce(ctx context.Context, epoch int64) (bool, error) {
	all, err := s.p.keys.All(ctx)
	own := ofEpoch(all, epoch)
	return len(own) > 0 && own[0].FromBlock > 0, err
}

// Begun puts the pair of an epoch in force.
func (s pairs) Begun(ctx context.Context, epoch, n int64) error { return s.p.keys.Begun(ctx, epoch, n) }

// blocks reads the blocks of the ledger in that store.
func (p *program) blocks(o ledger.Objects) ledger.Reader {
	of := func(pick func(all []domain.ReceiptKey, epoch int64) []domain.ReceiptKey) ledger.Keys {
		return func(ctx context.Context, epoch int64) (record.Keys, error) {
			all, err := p.keys.All(ctx)
			if err != nil {
				return nil, err
			}
			var keys []record.PublicKey
			for _, k := range pick(all, epoch) {
				key, err := record.NewPublicKey(k.Alg, k.PublicKey)
				if err != nil {
					return nil, err
				}
				keys = append(keys, key)
			}
			return record.KeysOf(keys...), nil
		}
	}
	return ledger.Reader{Objects: o, Keys: of(keysAt), Before: of(inForce)}
}

// listKeys is GET /vor/v1/keys. Whoever checks a receipt takes the key ids from the owner by another way.
func (p *program) listKeys(w http.ResponseWriter, r *http.Request) error {
	all, err := p.keys.All(r.Context())
	if err != nil {
		return err
	}
	// A pair that no block began signs nothing yet.
	keys := slices.DeleteFunc(all, func(k domain.ReceiptKey) bool { return k.FromBlock == 0 })
	return httpx.JSON(w, http.StatusOK, map[string]any{"keys": keys})
}
