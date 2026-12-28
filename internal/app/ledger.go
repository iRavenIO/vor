package app

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/store"
)

const objectStore = "odin.resource.object_store."

// objects is Vör's part of the object store that the settings name now. A changed setting is followed without a restart.
type objects struct {
	open func(ctx context.Context) (*blob.Store, error)

	mu    sync.Mutex
	store *blob.Store
}

func (p *program) objects() *objects {
	o := &objects{open: p.openObjects}
	for _, name := range []string{"endpoint", "region", "bucket", "access_key", "secret_key", "path_style"} {
		p.settings.OnChange(objectStore+name, o.forget)
	}
	return o
}

func (p *program) openObjects(ctx context.Context) (*blob.Store, error) {
	secret, err := p.settings.Secret(ctx, objectStore+"secret_key")
	if err != nil {
		return nil, err
	}
	defer clear(secret)
	return blob.Open(blob.Config{Endpoint: p.settings.Text(objectStore + "endpoint"), Region: p.settings.Text(objectStore + "region"),
		Bucket: p.settings.Text(objectStore + "bucket"), AccessKey: p.settings.Text(objectStore + "access_key"),
		SecretKey: string(secret), VirtualHost: !p.settings.Bool(objectStore + "path_style"), Tenant: p.tenant, Product: product})
}

func (o *objects) forget() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.store = nil
}

func (o *objects) now(ctx context.Context) (*blob.Store, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.store == nil {
		s, err := o.open(ctx)
		if err != nil {
			return nil, err
		}
		o.store = s
	}
	return o.store, nil
}

// Get opens an object.
func (o *objects) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	s, err := o.now(ctx)
	if err != nil {
		return nil, err
	}
	return s.Get(ctx, key)
}

// List names objects in order.
func (o *objects) List(ctx context.Context, prefix, after string) ([]blob.Object, error) {
	s, err := o.now(ctx)
	if err != nil {
		return nil, err
	}
	return s.List(ctx, prefix, after)
}

// PutIfAbsent writes an object that is not there.
func (o *objects) PutIfAbsent(ctx context.Context, key string, r io.Reader, size int64) (bool, error) {
	s, err := o.now(ctx)
	if err != nil {
		return false, err
	}
	return s.PutIfAbsent(ctx, key, r, size)
}

// epochKeys gives the public receipt keys of an epoch.
func (p *program) epochKeys(ctx context.Context, epoch int64) (record.Keys, error) {
	all, err := p.keys.All(ctx)
	if err != nil {
		return nil, err
	}
	var keys []record.PublicKey
	for _, k := range all {
		if k.Epoch == epoch {
			key, err := record.NewPublicKey(k.Alg, k.PublicKey)
			if err != nil {
				return nil, err
			}
			keys = append(keys, key)
		}
	}
	return record.KeysOf(keys...), nil
}

// newLedger makes the ledger of the ingest service. Its receipt keys are open.
func (p *program) newLedger() (*ledger.Ledger, error) {
	pair := p.signers.Load()
	if pair == nil {
		return nil, errors.New("the receipt keys are not open")
	}
	return ledger.New(ledger.Options{
		Reader: ledger.Reader{Objects: p.objects(), Keys: p.epochKeys},
		Marks:  &store.Marks{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Alerts: Alerts{Queue: p.queue}, Queue: p.queue, Clock: clock.System{},
		Epoch: pair.epoch, Signers: pair.signers, Tenant: p.tenant, Origin: p.baseURL,
		Gather: func() time.Duration { return time.Duration(p.settings.Int("vor.ledger.block_ms")) * time.Millisecond },
	}), nil
}

// keepLedger writes the ledger until ctx ends. It begins once the settings are there and the receipt keys are open.
func (p *program) keepLedger(ctx context.Context) {
	for !p.settings.Ready() || !p.tablesReady(ctx) || !p.canSign(ctx) {
		select {
		case <-ctx.Done():
			return
		case <-time.After(checkEvery):
		}
	}
	l, err := p.newLedger()
	if err != nil {
		return
	}
	l.Run(ctx)
}
