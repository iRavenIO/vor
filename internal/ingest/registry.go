// Package ingest takes senders in: their enrolment, their approval and their retirement.
//
// The ledger says which keys and which state a sender has. The Registry holds that in memory, from the "sender" entries of
// the blocks that this copy has read, and keeps the tables as a copy of it. A table is used at a start only, and only when
// it has the digest that a signed header names.
package ingest

import (
	"context"
	"crypto/sha512"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

const (
	// DifferAlert is raised while the senders that the tables hold are not those of the ledger.
	DifferAlert = "vor.senders.differ"
	// PendingAlert is raised while a sender waits longer than a day for its approval.
	PendingAlert = "vor.sender.pending"

	checkEvery   = time.Minute
	pendingAfter = 24 * time.Hour
	// most is how many ids an alert names.
	most = 100
	// tries is how often something is done again that another copy came in between.
	tries = 5
)

var (
	errNotReady = errors.New("the senders are being read again from the ledger")
	errStop     = errors.New("far enough")
)

// Rows are the tables. *store.Senders is one.
type Rows interface {
	All(ctx context.Context) ([]domain.Sender, int64, error)
	Apply(ctx context.Context, from, n int64, changed []domain.Sender) (bool, error)
	Replace(ctx context.Context, from, n int64, all []domain.Sender) (bool, error)
}

// Chain reads the blocks of the ledger. A ledger.Reader is one.
type Chain interface {
	Block(ctx context.Context, n int64) (*ledger.Block, error)
	Blocks(ctx context.Context, n int64, each func(b *ledger.Block) error) error
}

// Events tells other services what happened. A *queue.Conn is one.
type Events interface {
	PublishAs(ctx context.Context, subject, id string, actor queue.Actor, data any) error
}

// RegistryOptions are what a Registry works with. All are needed.
type RegistryOptions struct {
	Rows   Rows
	Chain  Chain
	Events Events
	Alerts ledger.Alerts
	Clock  clock.Clock
}

// change is an act of a block that the tables do not have yet.
type change struct {
	block              int64
	act, id, device, e string
}

// Registry knows every sender. Judge, Seen and Senders are for the ledger.Options of the same copy.
type Registry struct {
	o    RegistryOptions
	wake chan struct{}
	// keeping is held while the tables are kept.
	keeping sync.Mutex
	pending alarm
	differ  alarm
	// heads are where the streams stand. unreadable belongs to ReadBack.
	heads      *heads
	unreadable alarm

	mu     sync.Mutex
	loaded bool
	// agrees is false while the newest header does not name the digest of the state.
	agrees bool
	// now is the state after block n, sum its digest, and changed the last block with an act in it.
	now     state
	sum     record.Hash
	n       int64
	changed int64
	// written is the block that the tables stand at. waiting are the acts after it.
	written int64
	waiting []change
	// wrong is true when the tables have to be written anew.
	wrong bool
	// behind is true while the tables know a block that the store does not hold.
	behind bool
	// under gives for the object of an entry that this copy is about to write the ids of the keys that sealed it.
	under map[string][]string
}

// NewRegistry makes a Registry. It knows nothing until the ledger shows it a block.
func NewRegistry(o RegistryOptions) *Registry {
	return &Registry{o: o, wake: make(chan struct{}, 1), pending: alarm{key: PendingAlert}, differ: alarm{key: DifferAlert},
		heads: newHeads(o.Chain), unreadable: alarm{key: UnreadableAlert}, now: newState(), under: map[string][]string{}}
}

// run is the state while blocks are read one after the other.
type run struct {
	state   state
	sum     record.Hash
	n       int64
	changed int64
	agrees  bool
	acts    []change
}

// take does what a block says. The state of before stays as it was.
func (r *run) take(ctx context.Context, b *ledger.Block) error {
	if b.N != r.n+1 {
		return fmt.Errorf("senders: block %d does not follow block %d", b.N, r.n)
	}
	cloned := false
	next := r.state
	var acts []change
	for i, e := range b.Entries {
		if e.Kind != ledger.KindSender {
			continue
		}
		if !cloned {
			next, cloned = next.clone(), true
		}
		id, err := next.fold(e, b.N)
		if err != nil {
			// The entry stands in the ledger and is counted there, and it changes nothing.
			logx.Event(ctx, "senders.entry_without_effect")
			continue
		}
		act, _ := e.Value.Get("act").Text()
		acts = append(acts, change{block: b.N, act: act, id: id, device: next.senders[id].DeviceID, e: eventID(b.N, i, e)})
	}
	sum := r.sum
	if cloned {
		var err error
		if sum, err = next.digest(); err != nil {
			return err
		}
		r.changed = b.N
	}
	r.state, r.sum, r.n, r.agrees, r.acts = next, sum, b.N, sum == b.Senders, append(r.acts, acts...)
	return nil
}

// eventID is the same whenever and by whichever copy the event of an entry is sent.
func eventID(n int64, place int, e ledger.Entry) string { return entryID("evt", n, place, e) }

// entryID is an id for an entry of the ledger, with this prefix: the same for every copy.
func entryID(prefix string, n int64, place int, e ledger.Entry) string {
	const alphabet = "0123456789abcdefghjkmnpqrstvwxyz"
	sum := sha512.Sum384(fmt.Appendf(nil, "%d/%d/%s", n, place, e.Hash))
	out := make([]byte, 26)
	for i := range out {
		out[i] = alphabet[sum[i]%32]
	}
	out[0] = alphabet[sum[0]%8]
	return prefix + "_" + string(out)
}

// beginning is the run before block 1.
func beginning() (run, error) {
	s := newState()
	sum, err := s.digest()
	return run{state: s, sum: sum, agrees: true}, err
}

// Seen takes up a block. The first one makes it load the tables, or read the ledger where they do not hold.
func (r *Registry) Seen(ctx context.Context, b *ledger.Block) error {
	r.mu.Lock()
	loaded := r.loaded
	r.mu.Unlock()
	if !loaded {
		if err := r.load(ctx, b.N); err != nil {
			return err
		}
	}
	// The state may be further than this block, when it was loaded from the tables or read again. The heads are not.
	if err := r.heads.see(ctx, b); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if b.N <= r.n {
		return nil
	}
	next := r.running()
	if err := next.take(ctx, b); err != nil {
		return err
	}
	r.set(next)
	return nil
}

// running and set are called with the lock.
func (r *Registry) running() run {
	return run{state: r.now, sum: r.sum, n: r.n, changed: r.changed, agrees: r.agrees}
}

func (r *Registry) set(next run) {
	r.now, r.sum, r.n, r.changed, r.agrees = next.state, next.sum, next.n, next.changed, next.agrees
	r.waiting = append(r.waiting, next.acts...)
	if len(next.acts) > 0 || !next.agrees {
		select {
		case r.wake <- struct{}{}:
		default:
		}
	}
}

// load begins with the tables when their digest is that of the header they stand at, and else with block 1. Then it reads
// up to the block before upTo.
func (r *Registry) load(ctx context.Context, upTo int64) error {
	rows, applied, err := r.o.Rows.All(ctx)
	if err != nil {
		return unavailable(err)
	}
	next, err := beginning()
	if err != nil {
		return err
	}
	wrong := applied == 0 && len(rows) > 0
	if applied > 0 {
		b, err := r.o.Chain.Block(ctx, applied)
		if errs.Is(err, "not_found") {
			return r.tellBehind(ctx, applied)
		}
		if err != nil {
			return err
		}
		is, good := stateOf(rows)
		sum, err := is.digest()
		if err != nil {
			good = false
		}
		if good && sum == b.Senders {
			next = run{state: is, sum: sum, n: applied, changed: applied, agrees: true}
		} else {
			wrong = true
			logx.Event(ctx, "senders.tables_differ")
		}
	}
	err = r.o.Chain.Blocks(ctx, next.n, func(b *ledger.Block) error {
		// A table that did not hold is not read past, only up to: the tables may know more than upTo.
		if b.N >= upTo && b.N > applied {
			return errStop
		}
		return next.take(ctx, b)
	})
	if err != nil && !errors.Is(err, errStop) {
		return err
	}
	// The acts that the tables know were told of.
	next.acts = after(next.acts, applied)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.loaded, r.written, r.wrong = true, applied, wrong
	r.set(next)
	return nil
}

func after(acts []change, n int64) []change {
	for i, a := range acts {
		if a.block > n {
			return acts[i:]
		}
	}
	return nil
}

// Judge tells of each call whether its acts on senders and its segments fit the state after the newest block and the calls before.
func (r *Registry) Judge(calls [][]ledger.Entry) []error {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]error, len(calls))
	now, streams := r.now, map[streamID]head{}
	sent := map[string]bool{}
	for i, entries := range calls {
		segments := has(entries, ledger.KindSegment) || has(entries, ledger.KindFork) || has(entries, ledger.KindTombstone)
		if !acts(entries) && !segments {
			continue
		}
		if !r.loaded || !r.agrees || r.behind {
			out[i] = errNotReady
			continue
		}
		next, err := foldAll(now, entries, r.n+1)
		if err == nil {
			err = r.sealed(next, entries, sent)
		}
		if err == nil {
			err = now.moves(entries, r.o.Clock.Now().UnixMicro())
		}
		if err != nil {
			out[i] = err
			continue
		}
		if segments {
			after, err := r.heads.judge(next, streams, entries, r.o.Clock.Now().UnixMicro())
			if err != nil {
				out[i] = err
				continue
			}
			maps.Copy(streams, after)
			for _, e := range entries {
				if device, _ := e.Value.Get("device_id").Text(); e.Kind == ledger.KindSegment || e.Kind == ledger.KindFork {
					sent[device] = true
				}
			}
		}
		now = next
	}
	return out
}

// Under notes which keys sealed what the entries with these objects name, until the function that it gives is called. An
// entry does not say it, and the keys of the sender can change between the check of a seal and the block.
func (r *Registry) Under(keys []string, objects ...string) (done func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, o := range objects {
		r.under[o] = keys
	}
	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		for _, o := range objects {
			delete(r.under, o)
		}
	}
}

// sealed refuses records under a seal of keys that the sender no longer has, and new keys in a block that already takes
// records under the old ones. sent are the devices of these. It is called with the lock.
func (r *Registry) sealed(next state, entries []ledger.Entry, sent map[string]bool) error {
	for _, e := range entries {
		text := func(name string) string { t, _ := e.Value.Get(name).Text(); return t }
		if e.Kind == ledger.KindSender && text("act") == actKeysChanged && sent[text("device_id")] {
			return errMoved
		}
		if keys, noted := r.under[text("object")]; noted {
			if is, _ := next.device(text("device_id")); !slices.Equal(is.KeyIDs(), keys) {
				return errMoved
			}
		}
	}
	return nil
}

// moves refuses a move to another class while one waits for its time, and the withdrawal of one that counts already.
func (s state) moves(entries []ledger.Entry, at int64) error {
	for _, e := range entries {
		act, _ := e.Value.Get("act").Text()
		if e.Kind != ledger.KindSender || act != actClassed {
			continue
		}
		id, _ := e.Value.Get("id").Text()
		_, moved := e.Value.Get("from").Whole()
		if waits := s.senders[id].NextFrom > at; waits == moved {
			return errMoved
		}
	}
	return nil
}

// Moved gives the senders with a move to another class that does not count yet.
func (r *Registry) Moved() (out []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	at := r.o.Clock.Now().UnixMicro()
	for _, is := range r.now.sorted(nil) {
		if is.NextFrom > at && is.State != domain.SenderRetired {
			out = append(out, is.ID)
		}
	}
	return out
}

func acts(entries []ledger.Entry) bool { return has(entries, ledger.KindSender) }

func has(entries []ledger.Entry, kind string) bool {
	return slices.ContainsFunc(entries, func(e ledger.Entry) bool { return e.Kind == kind })
}

func foldAll(s state, entries []ledger.Entry, n int64) (state, error) {
	s = s.clone()
	for _, e := range entries {
		if e.Kind == ledger.KindSender {
			if _, err := s.fold(e, n); err != nil {
				return state{}, err
			}
		}
	}
	return s, nil
}

// Senders is the digest after the newest block and these entries, which were judged.
func (r *Registry) Senders(entries []ledger.Entry) (record.Hash, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.loaded {
		// Block 1 is written before there is one to see.
		first, err := beginning()
		return first.sum, err
	}
	if r.behind {
		return record.Hash{}, ledger.ErrBehind
	}
	if !acts(entries) {
		return r.sum, nil
	}
	next, err := foldAll(r.now, entries, r.n+1)
	if err != nil {
		return record.Hash{}, err
	}
	return next.digest()
}

// view gives the state, or errNotReady while it is not that of the ledger.
func (r *Registry) view() (state, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.behind {
		return state{}, ledger.ErrBehind
	}
	if !r.loaded || !r.agrees || r.wrong {
		return state{}, errNotReady
	}
	return r.now, nil
}

// Run keeps the tables until ctx ends: after each block with an act, and each minute.
func (r *Registry) Run(ctx context.Context) {
	tick := time.NewTicker(checkEvery)
	defer tick.Stop()
	for {
		check := false
		select {
		case <-ctx.Done():
			return
		case <-r.wake:
		case <-tick.C:
			check = true
		}
		err := r.Keep(ctx)
		if err == nil && check {
			err = r.Check(ctx)
		}
		if err != nil && ctx.Err() == nil {
			logx.Event(ctx, "senders.not_kept")
		}
	}
}

// Keep tells of the acts that the tables do not have, and then writes them. An event is sent before the tables say that
// its block is done, so a copy that stops in between loses none: the next one sends it again, under the same id.
func (r *Registry) Keep(ctx context.Context) error {
	r.keeping.Lock()
	defer r.keeping.Unlock()
	return r.keep(ctx)
}

func (r *Registry) keep(ctx context.Context) error {
	for range tries {
		r.mu.Lock()
		if !r.loaded || !r.agrees {
			r.mu.Unlock()
			return r.again(ctx)
		}
		now, n, from, waiting, wrong := r.now, r.n, r.written, r.waiting, r.wrong
		r.mu.Unlock()
		if n < from || (n == from && !wrong) {
			return nil // the tables know as much, or another copy has read more
		}
		if wrong {
			if err := r.differ.set(ctx, r.o, map[string]any{}); err != nil {
				return err
			}
		}
		only := map[string]bool{}
		for _, w := range waiting {
			only[w.id] = true
			if err := r.tell(ctx, w); err != nil {
				return err
			}
		}
		var ok bool
		var err error
		if wrong {
			ok, err = r.o.Rows.Replace(ctx, from, n, now.sorted(nil))
		} else {
			ok, err = r.o.Rows.Apply(ctx, from, n, now.sorted(only))
		}
		if err != nil {
			return unavailable(err)
		}
		if ok {
			r.kept(n, false)
			return nil
		}
		// Another copy was first, an older database was put back, or there is no mark yet.
		_, applied, err := r.o.Rows.All(ctx)
		if err != nil {
			return unavailable(err)
		}
		if applied == from {
			return nil
		}
		r.kept(applied, wrong || applied < from)
	}
	return nil
}

// kept notes where the tables stand.
func (r *Registry) kept(n int64, wrong bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.written, r.wrong, r.waiting = n, wrong, after(r.waiting, n)
}

// tell sends the event of an act. An act that has no event of its own is passed over.
func (r *Registry) tell(ctx context.Context, w change) error {
	if !slices.Contains([]string{actEnrolled, actApproved, actRetired, actForked, actKeysChanged}, w.act) {
		return nil
	}
	return r.o.Events.PublishAs(ctx, "odin.vor.sender."+strings.ReplaceAll(w.act, "-", "_"), w.e, queue.Actor{}, map[string]any{"sender_id": w.id, "device_id": w.device, "block": w.block})
}

// Check compares every row with the state, and tells of the senders that wait. Rows that differ are written anew from the
// whole ledger, and until then this copy takes no request that needs a sender.
func (r *Registry) Check(ctx context.Context) error {
	r.keeping.Lock()
	defer r.keeping.Unlock()
	for range tries {
		rows, applied, err := r.o.Rows.All(ctx)
		if err != nil {
			return unavailable(err)
		}
		r.mu.Lock()
		now, n, changed, ready := r.now, r.n, r.changed, r.loaded && r.agrees && !r.wrong
		if applied > n {
			r.mu.Unlock()
			return r.beyond(ctx, applied)
		}
		r.behind = false
		older := applied < r.written
		if !ready || (applied < changed && !older) {
			// They are not of one moment, or something is still to be written.
			r.mu.Unlock()
			return nil
		}
		is, good := stateOf(rows)
		if !older && good && reflect.DeepEqual(is, now) {
			r.mu.Unlock()
			if err := r.differ.set(ctx, r.o, nil); err != nil {
				return err
			}
			return r.wait(ctx, now)
		}
		// Only what the ledger says is used from here on. An older database is written anew from the state.
		r.agrees, r.wrong, r.written = older, true, applied
		r.mu.Unlock()
		logx.Event(ctx, "senders.tables_differ")
		if err := r.keep(ctx); err != nil {
			return err
		}
	}
	return nil
}

// beyond looks at a block that the tables know and this copy has not read. Another copy writes the tables after it has read
// the block back, so a block that is not there was in the store once, or somebody changed the number. Nobody can tell the
// two apart, and the tables may be the last to know of a lost block. So it is as with the mark of the ledger: nothing is
// written, in the ledger or over the tables, until a person has put it right.
func (r *Registry) beyond(ctx context.Context, applied int64) error {
	_, err := r.o.Chain.Block(ctx, applied)
	missing := errs.Is(err, "not_found")
	if err != nil && !missing {
		return err
	}
	r.mu.Lock()
	r.behind = missing
	r.mu.Unlock()
	if missing {
		return r.tellBehind(ctx, applied)
	}
	return nil
}

func (r *Registry) tellBehind(ctx context.Context, applied int64) error {
	logx.Event(ctx, "senders.block_missing")
	return errors.Join(fmt.Errorf("%w: the tables of the senders know block %d", ledger.ErrBehind, applied),
		r.differ.set(ctx, r.o, map[string]any{"n": applied}))
}

// again reads the whole ledger and takes what it says, and then writes the tables. It is called while the state is in
// doubt, with keeping held.
func (r *Registry) again(ctx context.Context) error {
	r.mu.Lock()
	loaded := r.loaded
	r.mu.Unlock()
	if !loaded {
		return nil
	}
	if err := r.differ.set(ctx, r.o, map[string]any{}); err != nil {
		return err
	}
	next, err := beginning()
	if err != nil {
		return err
	}
	for {
		if err := r.o.Chain.Blocks(ctx, next.n, func(b *ledger.Block) error { return next.take(ctx, b) }); err != nil {
			return err
		}
		r.mu.Lock()
		if next.n >= r.n {
			break
		}
		r.mu.Unlock()
	}
	next.acts = after(next.acts, r.n) // those before it wait already, or were told of
	r.set(next)
	r.wrong = true
	agrees := r.agrees
	r.mu.Unlock()
	if !agrees {
		// The newest header names senders that the entries do not give. The entries count, and the next block says so.
		logx.Event(ctx, "senders.header_differs")
		return errNotReady
	}
	return r.keep(ctx)
}

// wait tells of the senders that nobody approved for a day.
func (r *Registry) wait(ctx context.Context, now state) error {
	var late []string
	count := 0
	for _, is := range now.sorted(nil) {
		// The id was made at the enrolment, and it is in the signed digest.
		since, err := ids.Time(is.ID)
		if err == nil && is.State == domain.SenderPending && r.o.Clock.Now().Sub(since) >= pendingAfter {
			if count++; len(late) < most {
				late = append(late, is.ID)
			}
		}
	}
	if count == 0 {
		return r.pending.set(ctx, r.o, nil)
	}
	return r.pending.set(ctx, r.o, map[string]any{"senders": late, "count": count})
}

// alarm raises an alert each time while there is something to tell, and clears it once when it ends, also after a start:
// the copy that raised it may be gone. The ledger's goroutine and that of Run both set one.
type alarm struct {
	key string

	mu    sync.Mutex
	clear bool
}

func (a *alarm) set(ctx context.Context, o RegistryOptions, data map[string]any) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if data != nil {
		a.clear = false
		return o.Alerts.Raise(ctx, a.key, data)
	}
	if a.clear {
		return nil
	}
	err := o.Alerts.Clear(ctx, a.key)
	a.clear = err == nil
	return err
}

func unavailable(err error) error { return fmt.Errorf("%w: %w", ledger.ErrUnavailable, err) }
