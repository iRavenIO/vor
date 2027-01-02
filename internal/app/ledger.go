package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/migrate"
	"github.com/iRavenIO/odin/pkg/version"
	root "github.com/iRavenIO/vor"
	timecheck "github.com/iRavenIO/vor/internal/clock"
	ingestion "github.com/iRavenIO/vor/internal/ingest"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/note"
	"github.com/iRavenIO/vor/internal/persons"
	"github.com/iRavenIO/vor/internal/segment"
	"github.com/iRavenIO/vor/internal/stamp"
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
	// checking is held by the one check that runs. Two at once would take each other's probe for their own.
	checking chan struct{}

	mu      sync.Mutex
	stores  map[area]*blob.Store
	changes int
	// stop ends the check that runs, and nil says that none does.
	stop context.CancelFunc
	// overwrites is set while the settings name a store that writes over objects. It is not asked again, because each check
	// of it uses a new name, and a store that also keeps what is removed would fill up.
	overwrites error
}

// objects is one area.
type objects struct {
	*areas
	area area
}

func (o *areas) of(a area) *objects { return &objects{o, a} }

func newAreas(open func(ctx context.Context) (map[area]*blob.Store, error)) *areas {
	return &areas{open: open, checking: make(chan struct{}, 1)}
}

func (p *program) areas() *areas {
	// One name for each process: a probe that could not be removed is met again.
	probe := ids.New("probe")
	o := newAreas(func(ctx context.Context) (map[area]*blob.Store, error) {
		stores := map[area]*blob.Store{}
		for _, a := range []area{sealed, working} {
			s, err := p.openObjects(ctx, a, probe)
			if err != nil {
				return nil, err
			}
			stores[a] = s
		}
		return stores, nil
	})
	for _, name := range []string{"endpoint", "region", "bucket", "access_key", "secret_key", "path_style"} {
		p.settings.OnChange(objectStore+name, o.forget)
	}
	p.settings.OnChange(sealedBucket, o.forget)
	return o
}

// readAreas are the areas of the object store for a program that only reads: they are opened when somebody asks, and
// nothing is written to find out what the buckets allow.
func (p *program) readAreas() *areas {
	o := newAreas(func(ctx context.Context) (map[area]*blob.Store, error) {
		stores := map[area]*blob.Store{}
		for _, a := range []area{sealed, working} {
			s, err := p.openObjects(ctx, a, "")
			if err != nil {
				return nil, err
			}
			stores[a] = s
		}
		return stores, nil
	})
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
		return nil, notReady(ctx, a, "secret", err)
	}
	defer clear(secret)
	s, err := blob.Open(blob.Config{Endpoint: p.settings.Text(objectStore + "endpoint"), Region: p.settings.Text(objectStore + "region"),
		Bucket: bucket(p.settings.Text, a), AccessKey: p.settings.Text(objectStore + "access_key"),
		SecretKey: string(secret), VirtualHost: !p.settings.Bool(objectStore + "path_style"), Tenant: p.tenant, Product: product})
	if err != nil {
		return nil, notReady(ctx, a, "settings", err)
	}
	// Who only reads writes no probe.
	if probe == "" {
		return s, nil
	}
	if err := checkBucket(ctx, s, probe); err != nil {
		return nil, notReady(ctx, a, "no_answer", err)
	}
	return s, nil
}

// codeForm is the form of the codes of S3, such as NoSuchBucket. A bucket has no capital letters and an access key has more
// of them at its beginning, so neither passes for a code.
var codeForm = regexp.MustCompile(`^[A-Z]{1,2}[a-z][A-Za-z0-9]{1,60}$`)

// areaError names the area that did not pass.
type areaError struct {
	area area
	err  error
}

func (e *areaError) Error() string { return fmt.Sprintf("object store, %s area: %v", e.area, e.err) }
func (e *areaError) Unwrap() error { return e.err }

// notReady says in the log what is wrong with an area, and names the area in the error. Neither holds a name that a person
// typed: the error ends in the log too. The kind counts when the store gave no answer.
func notReady(ctx context.Context, a area, kind logx.Word, err error) error {
	told := &areaError{a, err}
	what := logx.Word("object_store.not_ready")
	switch {
	case errors.Is(err, errVersions):
		what = "object_store.keeps_versions"
	case errors.Is(err, errOverwrites):
		what = "object_store.overwrites"
	case errors.Is(err, context.Canceled):
		return told // nobody waits any more, and that is no fault of the store
	}
	if broken(err) {
		logx.Event(ctx, what, logx.Code(logx.Word(a)))
		return told
	}
	code, status := blob.Refusal(err)
	if status == 0 {
		logx.Event(ctx, what, logx.Code(logx.Word(a)), logx.ErrorKind(kind))
		return told
	}
	kind = "unknown"
	if codeForm.MatchString(code) {
		kind = logx.Word(code)
	}
	logx.Event(ctx, what, logx.Code(logx.Word(a)), logx.ErrorKind(kind), logx.Status(status))
	return told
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
	err := tryBucket(ctx, s, probe)
	if !errors.Is(err, errOverwrites) {
		return err
	}
	// The store may have been late with the removal of an earlier probe, and have done it between the two writes. No removal
	// of a name that was never used can be on its way.
	return tryBucket(ctx, s, ids.New("probe"))
}

func tryBucket(ctx context.Context, s bucketRules, probe string) error {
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
	o.stores, o.overwrites = nil, nil
	o.changes++
	if o.stop != nil {
		o.stop() // what it would find is about the settings of before
	}
}

// opened gives the stores when both areas have passed with the settings of now, and else nil. It never waits for a store.
func (o *areas) opened() (map[area]*blob.Store, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.stores, o.overwrites
}

// checkFor is how long one check may take. A store that takes a connection and says nothing would hold it for ten minutes.
const checkFor = time.Minute

// now gives the stores, and checks them first when that is due.
func (o *areas) now(ctx context.Context) (map[area]*blob.Store, error) {
	if stores, err := o.opened(); stores != nil || err != nil {
		return stores, err
	}
	select {
	case o.checking <- struct{}{}:
		defer func() { <-o.checking }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	for {
		// The check that this one waited for may have passed.
		if stores, err := o.opened(); stores != nil || err != nil {
			return stores, err
		}
		stores, changed, err := o.check(ctx)
		if !changed || ctx.Err() != nil {
			return stores, err
		}
	}
}

// check asks the stores, without the lock. It tells whether the settings changed meanwhile: its answer does not count then.
func (o *areas) check(ctx context.Context) (stores map[area]*blob.Store, changed bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, checkFor)
	defer cancel()
	o.mu.Lock()
	changes := o.changes
	o.stop = cancel
	o.mu.Unlock()
	stores, err = o.open(ctx)
	o.mu.Lock()
	defer o.mu.Unlock()
	o.stop = nil
	if changes != o.changes {
		return nil, true, context.Canceled
	}
	if err != nil {
		if errors.Is(err, errOverwrites) {
			o.overwrites = err
		}
		return nil, false, err
	}
	o.stores = stores
	return stores, false, nil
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

// Presign makes an address that allows one method on one object for a while.
func (o *objects) Presign(ctx context.Context, method, key string, life time.Duration) (string, error) {
	s, err := o.store(ctx)
	if err != nil {
		return "", err
	}
	return s.Presign(ctx, method, key, life)
}

// newRegistry makes what knows the senders.
func (p *program) newRegistry(o *objects) *ingestion.Registry {
	return ingestion.NewRegistry(ingestion.RegistryOptions{Rows: p.senderRows(), Chain: p.blocks(o),
		Events: p.queue, Alerts: p.alerts(), Clock: clock.System{}})
}

func (p *program) exportRows() *store.Exports {
	return &store.Exports{DB: p.db, Tenant: p.tenant, Clock: clock.System{}}
}

func (p *program) senderRows() *store.Senders {
	return &store.Senders{DB: p.db, Tenant: p.tenant, Clock: clock.System{}}
}

// judgeAll asks each judge about each call. A call fits when all say so, and else the first error is given.
func judgeAll(judges ...func(calls [][]ledger.Entry) []error) func(calls [][]ledger.Entry) []error {
	return func(calls [][]ledger.Entry) []error {
		out := make([]error, len(calls))
		for _, judge := range judges {
			for i, err := range judge(calls) {
				if out[i] == nil {
					out[i] = err
				}
			}
		}
		return out
	}
}

// seeAll gives each block to the senders, to the rules, to the deletions, to the notes and to the settings.
func seeAll(senders *ingestion.Registry, settings *entered, rules *ingestion.Rules, deletions *ingestion.Deleter, notes *ingestion.NoteKeeper, reviews *ingestion.ReviewKeeper) func(ctx context.Context, b *ledger.Block) error {
	return func(ctx context.Context, b *ledger.Block) error {
		if err := senders.Seen(ctx, b); err != nil {
			return err
		}
		rules.Seen(b)
		deletions.Seen(b)
		notes.Seen(b)
		reviews.Seen(b)
		return settings.Seen(ctx, b)
	}
}

// newDeleter makes what finishes the deletions, over the segments of ingest.
func (p *program) newDeleter(o *areas, segments *segment.Store) *ingestion.Deleter {
	return &ingestion.Deleter{Rows: &store.Deletions{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Chain: p.blocks(o.of(sealed)), Keys: segments,
		Exports: p.exportRows(), Files: o.of(working), Events: p.queue, Clock: clock.System{},
		KeepDays: func() int64 { return p.settings.Int("vor.backup.keep_days") }}
}

// newAsking makes what keeps the deletions that wait for a second person.
func (p *program) newAsking() *ingestion.Asking {
	return &ingestion.Asking{Rows: &store.Asked{DB: p.db, Tenant: p.tenant, Clock: clock.System{}}, Sealer: p.sealer, Tenant: p.tenant,
		Two: func() bool { return p.settings.Bool("vor.delete.two_person") }}
}

// newNotes makes what keeps the notes up with the ledger. It gets its ledger once that is there.
func (p *program) newNotes(o *areas) *ingestion.NoteKeeper {
	return &ingestion.NoteKeeper{Rows: &store.Notes{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Chain: p.blocks(o.of(sealed)), Files: o.of(working), Clock: clock.System{},
		KeepDays: func() int64 { return p.settings.Int("vor.notes.keep_days") },
		CopyDays: func() int64 { return p.settings.Int("vor.backup.keep_days") }}
}

// newReviews makes what keeps the list of the reviews.
func (p *program) newReviews(o *objects) *ingestion.ReviewKeeper {
	return &ingestion.ReviewKeeper{Rows: &store.Reviews{DB: p.db, Tenant: p.tenant, Clock: clock.System{}}, Chain: p.blocks(o),
		Alerts: p.alerts(), Clock: clock.System{}, EveryDays: func() int64 { return p.settings.Int("vor.review.every_days") }}
}

// newRules makes what knows the classes and the holds.
func (p *program) newRules(o *objects, moved func() []string) *ingestion.Rules {
	return ingestion.NewRules(ingestion.RulesOptions{Rows: &store.Rules{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Chain: p.blocks(o), Alerts: p.alerts(), Events: p.queue, Clock: clock.System{}, Moved: moved})
}

// newEntered makes what knows the settings that the ledger has.
func (p *program) newEntered() *entered {
	return newEntered(&store.Settings{DB: p.db, Tenant: p.tenant, Clock: clock.System{}}, func(name string) string {
		return written(p.settings.Defs()[name].Default)
	})
}

func (p *program) newLedger(o *objects, senders *ingestion.Registry, settings *entered, rules *ingestion.Rules,
	deletions *ingestion.Deleter, notes *ingestion.NoteKeeper, reviews *ingestion.ReviewKeeper) *ledger.Ledger {
	return ledger.New(ledger.Options{
		Reader: p.blocks(o),
		Marks:  &store.Marks{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Newest: &newestHead{cache: p.cache, tenant: p.tenant}, Later: &store.Marks{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Alerts: p.alerts(), Queue: p.queue, Clock: clock.System{},
		Pairs: pairs{p}, Tenant: p.tenant, Origin: p.baseURL,
		Gather: func() time.Duration { return time.Duration(p.settings.Int("vor.ledger.block_ms")) * time.Millisecond },
		Judge:  judgeAll(senders.Judge, settings.Judge, rules.Judge, notes.Judge), Seen: announcing(seeAll(senders, settings, rules, deletions, notes, reviews), p.written), Senders: senders.Senders,
	})
}

// newPersons makes what gives the persons their references.
func (p *program) newPersons(o *areas, l *ledger.Ledger) *persons.Persons {
	return persons.New(persons.Options{Objects: o.of(working), Sealer: p.sealer,
		Rows:  &store.Persons{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Chain: p.blocks(o.of(sealed)), Ledger: l,
		Alerts: p.alerts(), Clock: clock.System{}, Tenant: p.tenant, Names: p.names()})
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

// stayOpen checks the areas again after a change of the settings, until ctx ends. No request may come to do it: a service that
// is not ready gets none.
func (o *areas) stayOpen(ctx context.Context, again func() <-chan time.Time) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-again():
			if _, err := o.opened(); err != nil {
				// It is said again, and not asked again.
				if in := (*areaError)(nil); errors.As(err, &in) {
					logx.Event(ctx, "object_store.overwrites", logx.Code(logx.Word(in.area)))
				}
				continue
			}
			_, _ = o.now(ctx) // what is wrong is in the log
		}
	}
}

// stamping gives what asks the authority outside for a time stamp over the newest block, as the settings say.
func (p *program) stamping(l ingestion.Appender, blocks ingestion.Blocks) *ingestion.StampWatch {
	return &ingestion.StampWatch{Chain: l, Blocks: blocks, Alerts: p.alerts(), Clock: clock.System{},
		Address: func() string { return p.settings.Text("vor.time.tsa_url") },
		Certs:   func() []string { return p.settings.List("vor.time.tsa_certs") },
		Every: func() time.Duration {
			return time.Duration(p.settings.Int("vor.time.stamp_minutes")) * time.Minute
		},
		Ask: func(ctx context.Context, address string, hash []byte) ([]byte, *big.Int, error) {
			return stamp.Ask(ctx, nil, address, hash)
		}}
}

// storesOpen tells whether both areas have passed with the settings of now.
func (p *program) storesOpen() bool {
	o := p.objects.Load()
	if o == nil {
		return false
	}
	stores, _ := o.opened()
	return stores != nil
}

// keepLedger writes the ledger, and sweeps the openings of the persons, until ctx ends. It begins once the settings are
// there. It gives an error when a bucket is one that Vör must not write to, and the service then ends.
func (p *program) keepLedger(ctx context.Context) error {
	for !p.settings.Ready() || !p.tablesReady(ctx) {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(checkEvery):
		}
	}
	o := p.areas()
	p.objects.Store(o)
	soon := func() <-chan time.Time { return time.After(checkEvery) }
	if err := o.checked(ctx, soon); err != nil || ctx.Err() != nil {
		return err
	}
	for {
		again, err := p.follow(ctx, o, soon)
		if err != nil || !again || ctx.Err() != nil {
			return err
		}
		logx.Event(ctx, "ledger.begins_again")
	}
}

// follow makes all that follows the ledger and runs it until ctx ends or a restore is accepted, here or by another copy. What
// was read of the ledger before a restore speaks of blocks that are gone, so everything is then made anew: again is true.
func (p *program) follow(parent context.Context, o *areas, soon func() <-chan time.Time) (again bool, err error) {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	for {
		err := begun(ctx, p.restores(), p.blocks(o.of(sealed)))
		if err == nil {
			break
		}
		logx.Event(ctx, "ledger.restores_not_read", logx.ErrorKind("store"))
		select {
		case <-ctx.Done():
			return false, nil
		case <-soon():
		}
	}
	settings := p.newEntered()
	before := p.chronicle
	p.chronicle = newChronicle(settings, version.Release, record.HashOf(root.Forms).String())
	p.chronicle.takeOver(before)
	senders := p.newRegistry(o.of(sealed))
	p.written = make(chan int64, 16)
	segments := segment.New(segment.Options{Sealed: o.of(sealed), Working: o.of(working), Sealer: p.sealer, Clock: clock.System{}, Tenant: p.tenant})
	deletions := p.newDeleter(o, segments)
	rules := p.newRules(o.of(sealed), senders.Moved)
	notes := p.newNotes(o)
	reviews := p.newReviews(o.of(sealed))
	l := p.newLedger(o.of(sealed), senders, settings, rules, deletions, notes, reviews)
	who := p.newPersons(o, l)
	var sweeps sync.WaitGroup
	kick := make(chan struct{}, 1)
	for _, name := range ledger.Settings {
		p.settings.OnChange(name, func() {
			select {
			case kick <- struct{}{}:
			default:
			}
		})
	}
	// Without this the changes are still entered: they then say "system" for who made them.
	if err := p.queue.Follow(ctx, settingChanged, settings.hear); err != nil && ctx.Err() == nil {
		logx.Event(ctx, "setting.changes_not_followed", logx.ErrorKind("queue"))
	}
	sources := make(chan struct{}, 1)
	p.settings.OnChange("vor.time.sources", func() {
		select {
		case sources <- struct{}{}:
		default:
		}
	})
	sweeps.Go(func() {
		(&ingestion.ClockWatch{Chain: l, Alerts: p.alerts(), Clock: clock.System{}, Sources: &timecheck.Checker{
			Sources: func() []string { return p.settings.List("vor.time.sources") },
			MaxOffset: func() time.Duration {
				return time.Duration(p.settings.Int("vor.time.max_offset_ms")) * time.Millisecond
			},
			Now: time.Now,
		}}).Run(ctx, sources)
	})
	stamps := make(chan struct{}, 1)
	for _, name := range []string{"vor.time.tsa_url", "vor.time.tsa_certs", "vor.time.stamp_minutes"} {
		p.settings.OnChange(name, func() {
			select {
			case stamps <- struct{}{}:
			default:
			}
		})
	}
	sweeps.Go(func() { p.stamping(l, p.blocks(o.of(sealed))).Run(ctx, stamps) })
	sweeps.Go(func() {
		entering{entered: settings, follow: l.Follow, names: ledger.Settings, current: func(ctx context.Context, name string) (string, bool) {
			return settingNow(ctx, p.settings, name)
		}, append: l.Append, people: who}.run(ctx, kick)
	})
	sweeps.Go(func() { p.chronicle.run(ctx, l.Follow, l.Append) })
	sweeps.Go(func() { o.stayOpen(ctx, soon) })
	sweeps.Go(func() { who.Run(ctx) })
	sweeps.Go(func() { senders.Run(ctx) })
	sweeps.Go(func() { senders.ReadBack(ctx) })
	sweeps.Go(func() { rules.Run(ctx) })
	service := &ingestion.Service{Registry: senders, Ledger: l, People: who, Labels: p.senderRows(),
		Notes: &note.Notes{Objects: o.of(working), Sealer: p.sealer, Clock: clock.System{}, Tenant: p.tenant}, Cache: p.cache, Clock: clock.System{},
		Hints:  &ingestion.Hints{Cache: p.cache, Sealer: p.sealer, Clock: clock.System{}, Tenant: p.tenant},
		Origin: p.baseURL, AutoApprove: func() bool { return p.settings.Bool("vor.senders.auto_approve") },
		Segments: segments, Deletions: deletions, Rules: rules, Kept: notes, Reviews: reviews,
		Chain: l, Alerts: p.alerts(),
		MaxBatch:         func() int64 { return p.settings.Int("vor.ingest.max_batch_mb") << 20 },
		MaxWaiting:       func() int64 { return p.settings.Int("vor.ingest.max_waiting_mb") << 20 },
		MaxWaitingSender: func() int64 { return p.settings.Int("vor.ingest.max_waiting_sender_mb") << 20 }}
	// The index follows the ledger. Batches go on without it.
	traced := &trace{p: p}
	defer traced.close()
	rows := newCurrentIndex(p.indexRows(traced), p.restores())
	service.Index = rows
	deletions.Range = service.Range
	service.Accepter, service.Renewer, service.Introduced = l, l, who
	service.Silence = &ingestion.Silence{Rows: p.senderRows(), Registry: senders, Clock: clock.System{},
		Days: func() int64 { return p.settings.Int("vor.senders.silent_days") }}
	sweeps.Go(func() { service.Silence.Run(ctx) })
	service.Again = &ingestion.Again{Rows: p.restores(), End: service.EndAgain}
	service.Asking = p.newAsking()
	service.Erasures = &store.Erasures{DB: p.db, Tenant: p.tenant, Clock: clock.System{}}
	service.DelayDays = func() int64 { return p.settings.Int("vor.retention.delay_days") }
	sweeps.Go(func() { service.Again.Run(ctx) })
	notes.Ledger, notes.Ready = l, rules.Ready
	sweeps.Go(func() { notes.Run(ctx) })
	sweeps.Go(func() { reviews.Run(ctx) })
	sweeps.Go(func() { deletions.Run(ctx) })
	indexer, blocks := p.newIndexer(o, rows), make(chan struct{}, 1)
	p.indexer.Store(indexer)
	// The owner may name the trace store after the installation: the tables of the index are made then.
	tables := migrate.NewTraceStore(p.name, product, p.files, p.settings, p.cache, p.db)
	sweeps.Go(func() { tables.Keep(ctx) })
	sweeps.Go(func() { indexer.Run(ctx, blocks) })
	sweeps.Go(func() { p.announce(ctx, p.written) })
	sweeps.Go(func() { p.consumeIndex(ctx, blocks) })
	exporter := &ingestion.Exporter{Exports: p.exportRows(), People: who, Ledger: l,
		Blocks: p.blocks(o.of(sealed)), Events: p.queue}
	reads := &ingestion.Reads{People: who, Ledger: l, Blocks: p.blocks(o.of(sealed)), Clock: clock.System{}}
	checked := audits{chronicle: p.chronicle, entry: rules.Checked, follow: l.Follow, add: l.Append, newest: settings.newest}
	sweeps.Go(func() { p.consumeNotes(ctx, exporter.Note, reads.Begin, checked.note) })
	sweeps.Go(func() { p.consumeUsers(ctx, service.OwnerGone) })
	p.senders.Store(service)
	// Only ingest removes a waiting segment for its age.
	sweeps.Go(func() { service.RunSweep(ctx) })
	sweeps.Go(func() { service.RunAge(ctx) })
	sweeps.Go(func() { service.RunErasures(ctx) })
	l.Run(ctx)
	// The rest ends with it, and what it still says is of no use to anybody.
	cancel()
	sweeps.Wait()
	return l.Restarted(), nil
}
