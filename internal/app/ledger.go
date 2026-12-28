package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/persons"
	"github.com/iRavenIO/vor/internal/store"
)

const objectStore = "odin.resource.object_store."

// objects is Vör's part of the object store that the settings name now. A changed setting is followed without a restart.
type objects struct {
	open func(ctx context.Context) (*blob.Store, error)

	mu      sync.Mutex
	store   *blob.Store
	changes int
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
	s, err := blob.Open(blob.Config{Endpoint: p.settings.Text(objectStore + "endpoint"), Region: p.settings.Text(objectStore + "region"),
		Bucket: p.settings.Text(objectStore + "bucket"), AccessKey: p.settings.Text(objectStore + "access_key"),
		SecretKey: string(secret), VirtualHost: !p.settings.Bool(objectStore + "path_style"), Tenant: p.tenant, Product: product})
	if err != nil {
		return nil, err
	}
	if err := refuseVersions(ctx, s, p.settings.Text(objectStore+"bucket")); err != nil {
		if errors.Is(err, errVersions) {
			logx.Event(ctx, "object_store.keeps_versions")
		}
		return nil, err
	}
	return s, nil
}

var errVersions = errors.New("the bucket keeps old versions of its objects, so a key that Vör destroys could be brought back." +
	" Object Lock is not supported yet: give Vör a bucket that never had versions switched on")

// refuseVersions gives an error when the bucket keeps old versions. Destroying a data key is how Vör deletes, and a plain
// delete would leave the old key behind.
func refuseVersions(ctx context.Context, s interface {
	Versions(ctx context.Context) (bool, error)
}, bucket string) error {
	kept, err := s.Versions(ctx)
	if err != nil {
		return err
	}
	if kept {
		return fmt.Errorf("object store, bucket %q: %w", bucket, errVersions)
	}
	return nil
}

// forget is called when a setting changes, and must not wait for a store.
func (o *objects) forget() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.store = nil
	o.changes++
}

func (o *objects) now(ctx context.Context) (*blob.Store, error) {
	for {
		o.mu.Lock()
		s, changes := o.store, o.changes
		o.mu.Unlock()
		if s != nil {
			return s, nil
		}
		// Opening asks the store, which may not answer for minutes. So it is done without the lock.
		s, err := o.open(ctx)
		if err != nil {
			return nil, err
		}
		if o.keep(s, changes) {
			return s, nil
		}
	}
}

// keep tells whether the settings are still those that the store was opened with.
func (o *objects) keep(s *blob.Store, changes int) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if changes != o.changes {
		return false
	}
	o.store = s
	return true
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

// Delete removes an object. One that is not there is success.
func (o *objects) Delete(ctx context.Context, key string) error {
	s, err := o.now(ctx)
	if err != nil {
		return err
	}
	return s.Delete(ctx, key)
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
func (p *program) newLedger(o *objects) (*ledger.Ledger, error) {
	pair := p.signers.Load()
	if pair == nil {
		return nil, errors.New("the receipt keys are not open")
	}
	return ledger.New(ledger.Options{
		Reader: ledger.Reader{Objects: o, Keys: p.epochKeys},
		Marks:  &store.Marks{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Alerts: Alerts{Queue: p.queue}, Queue: p.queue, Clock: clock.System{},
		Epoch: pair.epoch, Signers: pair.signers, Tenant: p.tenant, Origin: p.baseURL,
		Gather: func() time.Duration { return time.Duration(p.settings.Int("vor.ledger.block_ms")) * time.Millisecond },
	}), nil
}

// newPersons makes what gives the persons their references.
func (p *program) newPersons(o *objects, l *ledger.Ledger) *persons.Persons {
	return persons.New(persons.Options{Objects: o, Sealer: p.sealer,
		Rows:  &store.Persons{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Chain: ledger.Reader{Objects: o, Keys: p.epochKeys}, Ledger: l,
		Alerts: Alerts{Queue: p.queue}, Clock: clock.System{}, Tenant: p.tenant})
}

// keepLedger writes the ledger, and sweeps the openings of the persons, until ctx ends. It begins once the settings are there and the receipt keys are open.
// It gives an error when the bucket is one that Vör must not write to, and the service then ends.
func (p *program) keepLedger(ctx context.Context) error {
	for !p.settings.Ready() || !p.tablesReady(ctx) || !p.canSign(ctx) {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(checkEvery):
		}
	}
	o := p.objects()
	if _, err := o.now(ctx); errors.Is(err, errVersions) {
		return err
	}
	l, err := p.newLedger(o)
	if err != nil {
		return err
	}
	var sweeps sync.WaitGroup
	sweeps.Go(func() { p.newPersons(o, l).Run(ctx) })
	l.Run(ctx)
	sweeps.Wait()
	return nil
}
