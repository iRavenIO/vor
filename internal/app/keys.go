package app

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"errors"
	"fmt"
	"net/http"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/internal/domain"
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

// firstKeys makes the pair of the first epoch when there is no key at all. Of several runs at once one pair stays.
func (p *program) firstKeys(ctx context.Context) error {
	have, err := p.keys.All(ctx)
	if err != nil || len(have) > 0 {
		return err
	}
	var pair []domain.ReceiptKey
	for _, alg := range algorithms {
		k, err := p.newKey(ctx, alg)
		if err != nil {
			return err
		}
		pair = append(pair, k)
	}
	if err := p.keys.Add(ctx, pair...); err != nil {
		return err
	}
	// What was stored must open before anything is signed with it.
	if _, err := p.openKeys(ctx); err != nil {
		return err
	}
	logx.Event(ctx, "receipt_keys.made", logx.Count(len(pair)))
	return nil
}

func (p *program) newKey(ctx context.Context, alg string) (domain.ReceiptKey, error) {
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
	k := domain.ReceiptKey{Epoch: 1, Alg: alg, KeyID: public.ID(), PublicKey: public.Raw(), FromBlock: 1}
	k.SealedPrivate, err = p.sealer.Seal(ctx, sealKey, private, place(p.tenant, k))
	return k, err
}

// pair is what signs the blocks of an epoch.
type pair struct {
	epoch   int64
	signers []record.Signer
}

// openKeys gives the pair of the newest epoch, ready to sign.
func (p *program) openKeys(ctx context.Context) (*pair, error) {
	all, err := p.keys.All(ctx)
	if err != nil {
		return nil, err
	}
	if len(all) == 0 {
		return nil, errNoKeys
	}
	newest := pair{epoch: all[len(all)-1].Epoch}
	keys := map[string]domain.ReceiptKey{}
	for _, k := range all {
		if k.Epoch == newest.epoch {
			keys[k.Alg] = k
		}
	}
	for _, alg := range algorithms {
		k, ok := keys[alg]
		if !ok {
			return nil, fmt.Errorf("the receipt key %s of epoch %d is missing", alg, newest.epoch)
		}
		private, err := p.sealer.Open(ctx, sealKey, k.SealedPrivate, place(p.tenant, k))
		if err != nil {
			return nil, err
		}
		signer, err := record.NewSigner(alg, private)
		clear(private)
		if err != nil {
			return nil, err
		}
		if signer.Public().ID() != k.KeyID {
			return nil, fmt.Errorf("the receipt key %s of epoch %d is not the one of its id", alg, k.Epoch)
		}
		newest.signers = append(newest.signers, signer)
	}
	return &newest, nil
}

// canSign tells whether the receipt keys are open, and opens them when they are not.
func (p *program) canSign(ctx context.Context) bool {
	if p.signers.Load() != nil {
		return true
	}
	opened, err := p.openKeys(ctx)
	if err != nil {
		logx.Event(ctx, "receipt_keys.not_opened")
		return false
	}
	p.signers.Store(opened)
	return true
}

// listKeys is GET /vor/v1/keys. Whoever checks a receipt takes the key ids from the owner by another way.
func (p *program) listKeys(w http.ResponseWriter, r *http.Request) error {
	keys, err := p.keys.All(r.Context())
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"keys": keys})
}
