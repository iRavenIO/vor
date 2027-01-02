package ingest

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

// StateAlert is raised while the tables of the classes and the holds are not what the ledger says.
const StateAlert = "vor.state.differ"

// RetentionAlert is raised while a change of a class or a move of a sender waits for its time.
const RetentionAlert = "vor.retention.pending"

// rulesEvery is the time between two looks at the tables.
const rulesEvery = time.Minute

// RuleRows are the tables of the classes and the holds: a copy of what the ledger says up to a block. *store.Rules is
// one.
type RuleRows interface {
	// Load gives every row and the block that the tables stand at.
	Load(ctx context.Context) (applied int64, changes []domain.ClassChange, holds []domain.Hold, err error)
	// Apply writes what the blocks after from and up to n say, all or nothing. It gives false and writes nothing when
	// the tables do not stand at from any more.
	Apply(ctx context.Context, from, n int64, changes []domain.ClassChange, held []domain.Hold,
		released []domain.Release, withdrawn []domain.Withdrawn) (bool, error)
	// Empty removes every row, so that the tables stand at no block.
	Empty(ctx context.Context) error
}

// RulesOptions are what Rules work with. All are needed.
type RulesOptions struct {
	Rows   RuleRows
	Chain  Chain
	Alerts ledger.Alerts
	Events Events
	Clock  clock.Clock
	// Moved gives the senders with a move to another class that does not count yet.
	Moved func() []string
}

// Rules know what a deletion is judged by: the classes and the holds that stand. They come from the ledger. The tables
// only spare the reading, and are held against the digest that the ledger names.
type Rules struct {
	o RulesOptions

	keeping sync.Mutex
	mu      sync.Mutex
	// now is what the ledger says up to block n. known is false until the tables were held against the ledger, and
	// while they differ from it.
	now   rules
	n     int64
	known bool
	// top is the newest block that this copy has seen. Nothing is judged while the rules are behind it.
	top int64
	// proposed are the histories of the streams that an act of this copy is about to end.
	proposed map[streamID]*proposal
	differ   alarm
	pending  alarm
	// actors are the references whose opening an act of this copy is about to end.
	actors map[string]*acted
	wake   chan struct{}
}

// proposal is the history of a stream, kept up with the ledger while acts of this copy need it.
type proposal struct {
	history
	// later are the blocks with an entry of the stream that came while its history was read.
	later []*ledger.Block
	read  bool
	users int
}

// NewRules makes rules that know nothing yet. Keep reads them.
func NewRules(o RulesOptions) *Rules {
	return &Rules{o: o, now: newRules(), proposed: map[streamID]*proposal{}, differ: alarm{key: StateAlert},
		pending: alarm{key: RetentionAlert}, actors: map[string]*acted{}, wake: make(chan struct{}, 1)}
}

// fresh tells whether the rules are those of the newest block. It is called with the lock.
func (r *Rules) fresh() bool { return r.known && r.n >= r.top }

// watch keeps what the ledger says of a stream from now on, until forget. It comes before the history is read, so that no
// entry falls between the reading and the judge.
func (r *Rules) watch(id streamID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p := r.proposed[id]
	if p == nil {
		p = &proposal{}
		r.proposed[id] = p
	}
	p.users++
}

// propose gives the history of a watched stream to the judge of the tombstone that follows.
func (r *Rules) propose(h history) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p := r.proposed[streamID{h.device, h.stream}]
	if p == nil || (p.read && h.last() <= p.last()) {
		return
	}
	for _, b := range p.later {
		h = h.take(b)
	}
	p.history, p.later, p.read = h, nil, true
}

func (r *Rules) forget(id streamID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if p := r.proposed[id]; p != nil {
		if p.users--; p.users == 0 {
			delete(r.proposed, id)
		}
	}
}

// Seen takes up a block that follows the newest known one. Another block is left to Keep.
func (r *Rules) Seen(b *ledger.Block) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.top = max(r.top, b.N)
	for ref, a := range r.actors {
		a.take(b, ref)
	}
	for id, p := range r.proposed {
		switch {
		case p.read:
			p.history = p.take(b)
		case slices.ContainsFunc(b.Entries, func(e ledger.Entry) bool { return stretchID(e) == id }):
			p.later = append(p.later, b)
		}
	}
	if b.N <= r.n {
		return
	}
	if !r.known || b.N != r.n+1 {
		r.kick()
		return
	}
	next, changed := r.now, false
	for i, e := range b.Entries {
		if !ruled(e.Kind) {
			continue
		}
		if !changed {
			next, changed = r.now.clone(), true
		}
		if next.fold(e, b.N, i, b.At) != nil || !states(e, next) {
			// The ledger holds an entry that the ones before it forbid. Nothing is deleted until somebody has looked.
			r.known = false
			r.kick()
			return
		}
	}
	if changed {
		r.kick() // the tables follow
	}
	r.now, r.n = next, b.N
}

// states tells whether an entry names the digest of the rules after it, or names none.
func states(e ledger.Entry, after rules) bool {
	state, has := e.Value.Get("state").Text()
	return !has || state == after.digest()
}

// withState gives an entry of these kinds with the digest of the rules after it. The judge refuses it when another one came first.
func (r *Rules) withState(members ...record.Member) (record.Value, error) {
	bare, err := ledger.NewEntry(record.ObjectValue(members...))
	if err != nil {
		return record.Value{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.fresh() {
		return record.Value{}, errMoved
	}
	after := r.now.clone()
	if err := after.fold(bare, r.n+1, 0, r.o.Clock.Now().UnixMicro()); err != nil {
		return record.Value{}, errMoved
	}
	return record.ObjectValue(append(members, text("state", after.digest()))...), nil
}

// Checked gives the entry of a check of the store. It names the state too, so that whoever reads back from the newest block
// for a state finds one within a day.
func (r *Rules) Checked(ctx context.Context, through, faults int64) (record.Value, error) {
	if err := r.Ready(ctx); err != nil {
		return record.Value{}, err
	}
	return r.withState(text("kind", ledger.KindChecked), record.Field("through", record.WholeValue(through)), record.Field("faults", record.WholeValue(faults)))
}

// view gives the rules as far as this copy read them. Nobody changes them: an entry makes new ones.
func (r *Rules) view() rules {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.now
}

// stands tells whether a hold stands.
func (r *Rules) stands(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.now.holds[id]
	return ok
}

func (r *Rules) kick() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// Judge refuses an entry whose state is not the one after all entries before it, and a tombstone that a hold or the
// floor of a class covers. A tombstone is judged with the history that the act of this copy read.
func (r *Rules) Judge(calls [][]ledger.Entry) []error {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]error, len(calls))
	now, histories := r.now, map[streamID]history{}
	for i, entries := range calls {
		next, cloned := now, false
		for place, e := range entries {
			id, s := stretchOf(e)
			h, read := histories[id]
			if p := r.proposed[id]; !read && p != nil && p.read {
				h, read = p.history, true
			}
			switch {
			case ruled(e.Kind):
				if !cloned {
					next, cloned = now.clone(), true
				}
				if !r.fresh() {
					out[i] = errs.New("state_unknown")
				} else if err := next.fold(e, r.n+1, place, r.o.Clock.Now().UnixMicro()); err != nil {
					out[i] = err // the time of the block is not known yet, and no digest hangs on it
				} else if state, _ := e.Value.Get("state").Text(); state != next.digest() {
					out[i] = errMoved
				}
			case e.Kind == ledger.KindSegment && read:
				histories[id] = h.with(e, r.o.Clock.Now().UnixMicro())
			case endedNote(e) != "":
				if !r.fresh() {
					out[i] = errs.New("state_unknown")
				} else {
					out[i] = next.forbidsNote()
				}
			case e.Kind == ledger.KindTombstone && erasedRef(e) != "":
				if !r.fresh() {
					out[i] = errs.New("state_unknown")
				} else {
					out[i] = r.keepsActor(erasedRef(e), next, append(calls[:i:i], entries[:place]))
				}
			case e.Kind == ledger.KindTombstone && id.stream != "":
				cause, _ := e.Value.Get("cause").Text()
				_, two := e.Value.Get("second").Get("ref").Text()
				head, ends := h.ends(s.last)
				switch {
				case !r.fresh():
					out[i] = errs.New("state_unknown")
				case !read:
					out[i] = errNotReady
				case !s.ok || s.first != 1 || !ends || head != s.head || h.closed || (s.last <= h.ended && (byAge(e) || s.last < h.last())):
					out[i] = errMoved
				default:
					if out[i] = next.forbids(h, s.last, cause, two, r.o.Clock.Now()); out[i] == nil {
						h.ended, h.closed = s.last, s.last == h.last() && !byAge(e)
						histories[id] = h
					}
				}
			}
			if out[i] != nil {
				break
			}
		}
		if out[i] == nil {
			now = next
		}
	}
	return out
}

func stretchID(e ledger.Entry) streamID {
	id, _ := stretchOf(e)
	return id
}

// Run keeps the tables until ctx ends: after each entry that changes them, and each minute.
func (r *Rules) Run(ctx context.Context) {
	for {
		if err := r.Keep(ctx); err != nil && ctx.Err() == nil {
			logx.Event(ctx, "rules.not_kept")
		}
		select {
		case <-ctx.Done():
			return
		case <-r.wake:
		case <-time.After(rulesEvery):
		}
	}
}

// Ready brings the rules up to the newest block when they are behind it. It gives state_unknown when that fails, and
// while another look at the tables runs.
func (r *Rules) Ready(ctx context.Context) error {
	fresh := func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.fresh()
	}
	if fresh() {
		return nil
	}
	if r.keeping.TryLock() {
		err := r.keep(ctx)
		r.keeping.Unlock()
		if err == nil && fresh() {
			return nil
		}
	}
	return errs.New("state_unknown")
}

// read is what one pass over the ledger gives: the rules after it, and what the tables lack.
type read struct {
	rules     rules
	to        int64
	changes   []domain.ClassChange
	held      []domain.Hold
	released  []domain.Release
	withdrawn []domain.Withdrawn
	events    []ruleEvent
	// marked is the digest of the rules after the block that was asked for, when the pass came so far.
	marked string
	// broken tells that an entry is not one that the entries before it allow.
	broken bool
}

// ruleEvent is the event of a hold that was set or released.
type ruleEvent struct {
	subject, id, hold string
	block             int64
}

// forward reads the blocks after from into the rules, and notes the digest after the block mark.
func (r *Rules) forward(ctx context.Context, from int64, start rules, mark int64) (read, error) {
	out := read{rules: start.clone(), to: from}
	note := func() {
		if out.to == mark {
			out.marked = out.rules.digest()
		}
	}
	note()
	err := r.o.Chain.Blocks(ctx, from, func(b *ledger.Block) error {
		for i, e := range b.Entries {
			if !ruled(e.Kind) {
				continue
			}
			if out.rules.fold(e, b.N, i, b.At) != nil {
				out.broken = true
				continue
			}
			out.broken = out.broken || !states(e, out.rules)
			text := func(name string) string { t, _ := e.Value.Get(name).Text(); return t }
			switch e.Kind {
			case kindRetention:
				changes := out.rules.classes[text("class")]
				out.changes = append(out.changes, changes[len(changes)-1])
			case kindWithdrawn:
				from, _ := e.Value.Get("from").Whole()
				out.withdrawn = append(out.withdrawn, domain.Withdrawn{Class: text("class"), From: from})
			case kindHold:
				out.held = append(out.held, out.rules.holds[text("id")])
				out.events = append(out.events, ruleEvent{"odin.vor.hold.set", entryID("evt", b.N, i, e), text("id"), b.N})
			case kindRelease:
				out.released = append(out.released, domain.Release{Hold: text("hold"), Block: b.N, Place: i})
				out.events = append(out.events, ruleEvent{"odin.vor.hold.released", entryID("evt", b.N, i, e), text("hold"), b.N})
			}
		}
		out.to = b.N
		note()
		return nil
	})
	return out, err
}

// stated walks back from block n to the newest entry of these kinds, and gives the digest that it names. Without one in
// the ledger it is the digest of no class and no hold. An entry that names none gives none: the whole ledger is read then.
func (r *Rules) stated(ctx context.Context, n int64) (string, error) {
	for ; n >= 1; n-- {
		b, err := r.o.Chain.Block(ctx, n)
		if err != nil {
			return "", err
		}
		for _, e := range slices.Backward(b.Entries) {
			if ruled(e.Kind) {
				state, _ := e.Value.Get("state").Text()
				return state, nil
			}
		}
	}
	return newRules().digest(), nil
}

// Keep holds the tables against the ledger and brings them up to the newest block. Tables that differ are built again
// from the whole ledger, and until then nothing is deleted. It is safe to call at any time and from several copies.
func (r *Rules) Keep(ctx context.Context) error {
	r.keeping.Lock()
	defer r.keeping.Unlock()
	return r.keep(ctx)
}

func (r *Rules) keep(ctx context.Context) error {
	applied, changes, holds, err := r.o.Rows.Load(ctx)
	if err != nil {
		return unavailable(err)
	}
	r.mu.Lock()
	known, n, memory := r.known, r.n, r.now
	r.mu.Unlock()
	start := rulesOf(changes, holds)
	// What the tables must say at their block: what this copy read from the ledger, or the digest that an entry names.
	want, mark := "", n
	switch {
	case !known:
		if want, err = r.stated(ctx, applied); err != nil {
			return unavailable(err)
		}
		mark = applied
	case applied >= n:
		ahead, err := r.forward(ctx, n, memory, applied)
		if err != nil {
			return unavailable(err)
		}
		want, mark = ahead.marked, applied
	default:
		want = memory.digest()
	}
	got, err := r.forward(ctx, applied, start, mark)
	if err != nil {
		return unavailable(err)
	}
	if got.marked != want || (got.broken && applied > 0) {
		r.unknown(ctx, map[string]any{"applied": applied})
		if err := r.o.Rows.Empty(ctx); err != nil {
			return unavailable(err)
		}
		applied = 0
		if got, err = r.forward(ctx, 0, newRules(), 0); err != nil {
			return unavailable(err)
		}
	}
	if got.broken {
		// The ledger itself has an entry that the ones before it forbid. No table heals that.
		r.unknown(ctx, map[string]any{"applied": applied, "ledger": true})
		return nil
	}
	if got.to > applied {
		// The events go before the tables say that their blocks are done, so a copy that stops in between loses none. The next
		// one sends them again under the same ids.
		for _, t := range got.events {
			if err := r.o.Events.PublishAs(ctx, t.subject, t.id, queue.Actor{}, map[string]any{"hold_id": t.hold, "block": t.block}); err != nil {
				return unavailable(err)
			}
		}
		// Another copy may be first. Its rows are held against the ledger at the next look.
		if _, err := r.o.Rows.Apply(ctx, applied, got.to, got.changes, got.held, got.released, got.withdrawn); err != nil {
			return unavailable(err)
		}
	}
	r.mu.Lock()
	if !r.known || got.to >= r.n {
		r.now, r.n, r.known = got.rules, got.to, true
	}
	if !r.fresh() {
		r.kick()
	}
	r.mu.Unlock()
	if err := r.differ.set(ctx, RegistryOptions{Alerts: r.o.Alerts}, nil); err != nil {
		logx.Event(ctx, "rules.alert_not_told")
	}
	if err := r.pending.set(ctx, RegistryOptions{Alerts: r.o.Alerts}, r.waiting(got.rules)); err != nil {
		logx.Event(ctx, "rules.alert_not_told")
	}
	return nil
}

// waiting says what the alert of the changes that wait says, or gives nil when none does.
func (r *Rules) waiting(now rules) map[string]any {
	at := r.o.Clock.Now().UnixMicro()
	var classes, senders []string
	for _, name := range slices.Sorted(maps.Keys(now.classes)) {
		if now.pending(name, at) != nil {
			classes = append(classes, name)
		}
	}
	if r.o.Moved != nil {
		senders = r.o.Moved()
	}
	if len(classes)+len(senders) == 0 {
		return nil
	}
	return map[string]any{"classes": classes[:min(len(classes), most)], "senders": senders[:min(len(senders), most)], "count": len(classes) + len(senders)}
}

// unknown says that the tables are not what the ledger says, and that nothing is deleted until they are.
func (r *Rules) unknown(ctx context.Context, data map[string]any) {
	r.mu.Lock()
	r.known = false
	r.mu.Unlock()
	if err := r.differ.set(ctx, RegistryOptions{Alerts: r.o.Alerts}, data); err != nil {
		logx.Event(ctx, "rules.alert_not_told")
	}
}
