package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	ingestion "github.com/iRavenIO/vor/internal/ingest"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/note"
	"github.com/iRavenIO/vor/internal/persons"
	"github.com/iRavenIO/vor/internal/store"
)

const objectStore = "odin.resource.object_store."

// sealedBucket is the setting that names a bucket for the sealed area alone.
const sealedBucket = "vor.store.sealed_bucket"

// area is a part of Vör in the object store. What is sealed is written once: ledger/, seg/, fork/ and key/. In the working
// area Vör also removes objects: wait/, export/, who/ and note/.
type area string

const (
	sealed  area = "sealed"
	working area = "working"
)

// areas are both, in the object store that the settings name now. A changed setting is followed without a restart. They are
// opened together: when one of them breaks a rule, nothing is written into the other either.
type areas struct {
	open func(ctx context.Context) (map[area]*blob.Store, error)

	mu      sync.Mutex
	stores  map[area]*blob.Store
	changes int
}

// objects is one area.
type objects struct {
	*areas
	area area
}

func (o *areas) of(a area) *objects { return &objects{o, a} }

func (p *program) areas() *areas {
	// One name for each process: a probe that could not be removed is met again, and there is never more than one.
	probe := ids.New("probe")
	checking := make(chan struct{}, 1)
	o := &areas{open: func(ctx context.Context) (map[area]*blob.Store, error) {
		// Two checks at once would take each other's probe for their own.
		select {
		case checking <- struct{}{}:
			defer func() { <-checking }()
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		stores := map[area]*blob.Store{}
		for _, a := range []area{sealed, working} {
			s, err := p.openObjects(ctx, a, probe)
			if err != nil {
				return nil, err
			}
			stores[a] = s
		}
		return stores, nil
	}}
	for _, name := range []string{"endpoint", "region", "bucket", "access_key", "secret_key", "path_style"} {
		p.settings.OnChange(objectStore+name, o.forget)
	}
	p.settings.OnChange(sealedBucket, o.forget)
	return o
}

// bucket gives the bucket of an area.
func bucket(text func(name string) string, a area) string {
	if own := text(sealedBucket); a == sealed && own != "" {
		return own
	}
	return text(objectStore + "bucket")
}

func (p *program) openObjects(ctx context.Context, a area, probe string) (*blob.Store, error) {
	secret, err := p.settings.Secret(ctx, objectStore+"secret_key")
	if err != nil {
		return nil, err
	}
	defer clear(secret)
	name := bucket(p.settings.Text, a)
	s, err := blob.Open(blob.Config{Endpoint: p.settings.Text(objectStore + "endpoint"), Region: p.settings.Text(objectStore + "region"),
		Bucket: name, AccessKey: p.settings.Text(objectStore + "access_key"),
		SecretKey: string(secret), VirtualHost: !p.settings.Bool(objectStore + "path_style"), Tenant: p.tenant, Product: product})
	if err == nil {
		err = checkBucket(ctx, s, probe)
	}
	if err == nil {
		return s, nil
	}
	what := logx.Word("object_store.not_ready")
	switch {
	case errors.Is(err, errVersions):
		what = "object_store.keeps_versions"
	case errors.Is(err, errOverwrites):
		what = "object_store.overwrites"
	}
	logx.Event(ctx, what, logx.Code(logx.Word(a)))
	return nil, fmt.Errorf("object store, %s area, bucket %q: %w", a, name, err)
}

var (
	errVersions = errors.New("the bucket keeps old versions of its objects, so a key that Vör destroys could be brought back." +
		" Object Lock is not supported yet: give Vör a bucket that never had versions switched on")
	errOverwrites = errors.New("the store cannot write an object only when there is none of that name." +
		" Two copies of Vör could then replace each other's blocks: give Vör a store with conditional writes")
)

// broken tells whether an error is that of a rule. Trying again does not help then.
func broken(err error) bool { return errors.Is(err, errVersions) || errors.Is(err, errOverwrites) }

type bucketRules interface {
	Versions(ctx context.Context) (bool, error)
	PutIfAbsent(ctx context.Context, key string, r io.Reader, size int64) (bool, error)
	Delete(ctx context.Context, key string) error
}

// probeFor is how long the removal of a probe may take, also when nobody waits for the check any more.
const probeFor = 10 * time.Second

// checkBucket gives an error when a bucket breaks a rule. No area may keep old versions: destroying a key or an opening is
// how Vör deletes, and a plain delete would leave the old one behind. And a second write of one name must be refused. The
// versions are asked first, so that nothing is written into a bucket that keeps them.
func checkBucket(ctx context.Context, s bucketRules, probe string) error {
	kept, err := s.Versions(ctx)
	if err != nil {
		return err
	}
	if kept {
		return errVersions
	}
	key := "probe/" + probe
	put := func() (bool, error) {
		wrote, err := s.PutIfAbsent(ctx, key, strings.NewReader(probe), int64(len(probe)))
		if _, status := blob.Refusal(err); status == http.StatusNotImplemented {
			return false, errOverwrites
		}
		return wrote, err
	}
	// The first answer does not count: the probe of an earlier check may still be there.
	_, err = put()
	if err == nil {
		var again bool
		if again, err = put(); err == nil && again {
			err = errOverwrites
		}
	}
	// A write that failed may have been done all the same.
	end, cancel := context.WithTimeout(context.WithoutCancel(ctx), probeFor)
	defer cancel()
	return errors.Join(err, s.Delete(end, key))
}

// forget is called when a setting changes, and must not wait for a store.
func (o *areas) forget() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.stores = nil
	o.changes++
}

func (o *areas) now(ctx context.Context) (map[area]*blob.Store, error) {
	for {
		o.mu.Lock()
		stores, changes := o.stores, o.changes
		o.mu.Unlock()
		if stores != nil {
			return stores, nil
		}
		// Opening asks the store, which may not answer for minutes. So it is done without the lock.
		stores, err := o.open(ctx)
		if err != nil {
			return nil, err
		}
		if o.keep(stores, changes) {
			return stores, nil
		}
	}
}

// keep tells whether the settings are still those that the stores were opened with.
func (o *areas) keep(stores map[area]*blob.Store, changes int) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if changes != o.changes {
		return false
	}
	o.stores = stores
	return true
}

func (o *objects) store(ctx context.Context) (*blob.Store, error) {
	stores, err := o.now(ctx)
	return stores[o.area], err
}

// Get opens an object.
func (o *objects) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	s, err := o.store(ctx)
	if err != nil {
		return nil, err
	}
	return s.Get(ctx, key)
}

// List names objects in order.
func (o *objects) List(ctx context.Context, prefix, after string) ([]blob.Object, error) {
	s, err := o.store(ctx)
	if err != nil {
		return nil, err
	}
	return s.List(ctx, prefix, after)
}

// PutIfAbsent writes an object that is not there.
func (o *objects) PutIfAbsent(ctx context.Context, key string, r io.Reader, size int64) (bool, error) {
	s, err := o.store(ctx)
	if err != nil {
		return false, err
	}
	return s.PutIfAbsent(ctx, key, r, size)
}

// Delete removes an object. One that is not there is success.
func (o *objects) Delete(ctx context.Context, key string) error {
	s, err := o.store(ctx)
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

// newRegistry makes what knows the senders.
func (p *program) newRegistry(o *objects) *ingestion.Registry {
	return ingestion.NewRegistry(ingestion.RegistryOptions{Rows: p.senderRows(), Chain: ledger.Reader{Objects: o, Keys: p.epochKeys},
		Events: p.queue, Alerts: Alerts{Queue: p.queue}, Clock: clock.System{}})
}

func (p *program) senderRows() *store.Senders {
	return &store.Senders{DB: p.db, Tenant: p.tenant, Clock: clock.System{}}
}

// newLedger makes the ledger of the ingest service. Its receipt keys are open.
func (p *program) newLedger(o *objects, senders *ingestion.Registry) (*ledger.Ledger, error) {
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
		Judge:  senders.Judge, Seen: senders.Seen, Senders: senders.Senders,
	}), nil
}

// newPersons makes what gives the persons their references.
func (p *program) newPersons(o *areas, l *ledger.Ledger) *persons.Persons {
	return persons.New(persons.Options{Objects: o.of(working), Sealer: p.sealer,
		Rows:  &store.Persons{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Chain: ledger.Reader{Objects: o.of(sealed), Keys: p.epochKeys}, Ledger: l,
		Alerts: Alerts{Queue: p.queue}, Clock: clock.System{}, Tenant: p.tenant})
}

// checked waits until both areas keep the rules. It gives an error when one breaks a rule, and nothing is written then.
func (o *areas) checked(ctx context.Context, again func() <-chan time.Time) error {
	for {
		_, err := o.now(ctx)
		if err == nil || broken(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-again():
		}
	}
}

// keepLedger writes the ledger, and sweeps the openings of the persons, until ctx ends. It begins once the settings are
// there and the receipt keys are open. It gives an error when a bucket is one that Vör must not write to, and the service
// then ends.
func (p *program) keepLedger(ctx context.Context) error {
	for !p.settings.Ready() || !p.tablesReady(ctx) || !p.canSign(ctx) {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(checkEvery):
		}
	}
	o := p.areas()
	if err := o.checked(ctx, func() <-chan time.Time { return time.After(checkEvery) }); err != nil || ctx.Err() != nil {
		return err
	}
	senders := p.newRegistry(o.of(sealed))
	l, err := p.newLedger(o.of(sealed), senders)
	if err != nil {
		return err
	}
	who := p.newPersons(o, l)
	var sweeps sync.WaitGroup
	sweeps.Go(func() { who.Run(ctx) })
	sweeps.Go(func() { senders.Run(ctx) })
	p.senders.Store(&ingestion.Service{Registry: senders, Ledger: l, People: who, Labels: p.senderRows(),
		Notes: &note.Notes{Objects: o.of(working), Sealer: p.sealer, Clock: clock.System{}, Tenant: p.tenant}, Cache: p.cache, Clock: clock.System{},
		Origin: p.baseURL, AutoApprove: func() bool { return p.settings.Bool("vor.senders.auto_approve") }})
	l.Run(ctx)
	sweeps.Wait()
	return nil
}
