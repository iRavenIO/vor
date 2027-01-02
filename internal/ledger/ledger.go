package ledger

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/vor/internal/domain"
)

const (
	// A block takes no more than this. A receipt holds the hash of every entry of its block.
	maxEntries = 1000
	maxBytes   = 4 << 20

	// lookEvery is how often a copy looks at the ledger when nobody asks it to write.
	lookEvery = time.Minute
	markEvery = time.Minute
	idleAfter = time.Hour
	gapAfter  = 2 * time.Hour

	// DamagedAlert is raised while an object stands in the ledger that is not the block it should be.
	DamagedAlert = "vor.ledger.damaged"
	indexSubject = "odin.cmd.vor.index"
)

var (
	// ErrDropped says that the entries no longer fit what the ledger says. None of the call's entries was written.
	ErrDropped = errors.New("ledger: the entries no longer fit")
	// ErrRefused says that the ledger does not take such entries from a caller.
	ErrRefused = errors.New("ledger: these entries cannot be taken")
	// ErrStopped says that this copy no longer writes.
	ErrStopped = errors.New("ledger: this copy is stopping")

	errNotJudged = errors.New("not every call was judged")
	errMissing   = errors.New("it is missing, and a later one is there")
	errMarked    = errors.New("it is not the one that was marked")
)

// Marks keeps the newest block that a copy has written or read, outside the object store.
type Marks interface {
	// Mark gives the mark, or false when there is none.
	Mark(ctx context.Context) (domain.Mark, bool, error)
	// SetMark moves the mark forward, never back.
	SetMark(ctx context.Context, m domain.Mark) error
}

// Alerts tells of an alert and of its end.
type Alerts interface {
	Raise(ctx context.Context, key string, data map[string]any) error
	Clear(ctx context.Context, key string) error
}

// Options are what a ledger is made of. Judge, Seen and Senders may be nil.
type Options struct {
	Reader
	Marks Marks
	// Newest and Later may be nil. Without them only the mark says that the store is behind.
	Newest Newest
	Later  Later
	Alerts Alerts
	Queue  queue.Publisher
	Clock  clock.Clock
	// Pairs are the receipt keys that sign new blocks.
	Pairs          Pairs
	Tenant, Origin string
	// Gather is how long entries are gathered for one block.
	Gather func() time.Duration
	// Judge answers for each call, in order, whether its entries still fit the state after the newest block and after
	// the calls before it. Nil means that they fit.
	Judge func(calls [][]Entry) []error
	// Seen is called with each block in order, before anything is judged against it. The first one is the block of the
	// mark, or block 1 where there is no mark. After an error the block is not taken up, and Seen gets it again.
	Seen func(ctx context.Context, b *Block) error
	// Senders is the digest of all senders after the newest block and these entries.
	Senders func(entries []Entry) (record.Hash, error)
	// Newer are reserved kinds that this ledger writes all the same. Only a test sets it, to play a newer version that
	// writes to the same store.
	Newer []string
}

// noSenders is the digest of an empty list.
func noSenders([]Entry) (record.Hash, error) { return record.HashOf([]byte("[]")), nil }

// Ledger appends blocks. Many copies may write to one store.
type Ledger struct {
	o     Options
	calls chan *call
	// asks are the callers that wait until every block was read.
	asks chan *call
	// turns are the changes of the receipt keys.
	turns chan *turn
	done  chan struct{}

	// What follows belongs to the goroutine of Run.
	head   Header
	hash   record.Hash
	signed []byte
	pair   pair
	// noted is what this copy put last in the other place for the newest header.
	noted    string
	checked  domain.Mark
	markedAt time.Time
	over     *call
	ignored  atomic.Int64
	// again is closed once a restore was accepted.
	again chan struct{}
	once  sync.Once
	// missed is the head that this copy noted last as one that the store lacks.
	missed domain.Mark
	// waited says that this copy found the store behind and has not read it whole since.
	waited bool
	// found are the later heads that the store holds again, or that a restore gave up.
	found map[domain.Mark]bool
	// stuck is where the last reading found an object that is no block, and no block that passes it.
	stuck          stuck
	damage, behind bell
}

type call struct {
	ctx     context.Context
	entries []Entry
	size    int
	answer  chan answer
}

type answer struct {
	receipt *Receipt
	err     error
}

// New makes a ledger. Run does its work.
func New(o Options) *Ledger {
	if o.Judge == nil {
		o.Judge = func(calls [][]Entry) []error { return make([]error, len(calls)) }
	}
	if o.Seen == nil {
		o.Seen = func(context.Context, *Block) error { return nil }
	}
	if o.Senders == nil {
		o.Senders = noSenders
	}
	if o.Newest == nil {
		o.Newest = nowhere{}
	}
	if o.Later == nil {
		o.Later = nowhere{}
	}
	return &Ledger{again: make(chan struct{}), o: o, calls: make(chan *call), asks: make(chan *call), turns: make(chan *turn), done: make(chan struct{}), found: map[domain.Mark]bool{}}
}

// Append puts the entries of one call into one block and answers when that block was read back. After any error but
// ErrDropped and ErrRefused the entries may still have reached the ledger.
func (l *Ledger) Append(ctx context.Context, entries ...record.Value) (*Receipt, error) {
	c := &call{ctx: ctx, answer: make(chan answer, 1)}
	for _, v := range entries {
		e, err := NewEntry(v)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrRefused, err)
		}
		if e.Kind == kindEpoch || e.Kind == kindIdle {
			return nil, fmt.Errorf("%w: only the ledger writes the kind %s", ErrRefused, e.Kind)
		}
		newer := slices.Contains(l.o.Newer, e.Kind)
		if slices.Contains(reserved, e.Kind) && !newer {
			return nil, fmt.Errorf("%w: the kind %s is reserved", ErrRefused, e.Kind)
		}
		if !e.Known() && !newer {
			return nil, fmt.Errorf("%w: an entry has not the form of its kind", ErrRefused)
		}
		c.entries, c.size = append(c.entries, e), c.size+len(e.Line)+1
	}
	if len(c.entries) == 0 || len(c.entries) > maxEntries || c.size > maxBytes {
		return nil, fmt.Errorf("%w: there are none, or more than one block takes", ErrRefused)
	}
	return l.wait(ctx, l.calls, c)
}

// Follow answers when this copy has read every block that was in the store when it was called.
func (l *Ledger) Follow(ctx context.Context) error {
	_, err := l.wait(ctx, l.asks, &call{ctx: ctx, answer: make(chan answer, 1)})
	return err
}

func (l *Ledger) wait(ctx context.Context, to chan<- *call, c *call) (*Receipt, error) {
	select {
	case to <- c:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-l.done:
		return nil, ErrStopped
	}
	select {
	case a := <-c.answer:
		return a.receipt, a.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Restarted is true once a restore was accepted, here or by another copy. What this copy knows then belongs to blocks that
// are given up: Run ends, and the caller makes everything anew.
func (l *Ledger) Restarted() bool {
	select {
	case <-l.again:
		return true
	default:
		return false
	}
}

func (l *Ledger) restart() { l.once.Do(func() { close(l.again) }) }

// Run writes what callers append until ctx ends or a restore was accepted. It is called once.
func (l *Ledger) Run(ctx context.Context) {
	defer close(l.done)
	look := time.NewTicker(lookEvery)
	defer look.Stop()
	l.Look(ctx)
	for {
		if l.Restarted() {
			if l.over != nil {
				l.over.answer <- answer{err: ErrStopped}
			}
			return
		}
		if l.over != nil {
			l.write(ctx, l.gather(ctx))
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-l.again:
		case <-look.C:
			l.Look(ctx)
		case c := <-l.asks:
			l.reply(ctx, c)
		case t := <-l.turns:
			b, err := l.renew(ctx, t)
			t.answer <- turned{b, err}
		case c := <-l.calls:
			l.over = c
		}
	}
}

// reply reads what is new for a caller that waits for it.
func (l *Ledger) reply(ctx context.Context, c *call) {
	err := l.follow(ctx)
	l.tell(ctx, err)
	c.answer <- answer{err: err}
}

// gather begins with the call that waits and takes others until the time is over or the block is full.
func (l *Ledger) gather(ctx context.Context) []*call {
	calls := []*call{l.over}
	count, size := len(l.over.entries), l.over.size
	l.over = nil
	end := time.NewTimer(l.o.Gather())
	defer end.Stop()
	for count < maxEntries {
		select {
		case <-ctx.Done():
			return calls
		case <-end.C:
			return calls
		case c := <-l.asks:
			l.reply(ctx, c)
		case c := <-l.calls:
			if count+len(c.entries) > maxEntries || size+c.size > maxBytes {
				l.over = c
				return calls
			}
			calls, count, size = append(calls, c), count+len(c.entries), size+c.size
		}
	}
	return calls
}

// Look reads what is new, begins the ledger where there is none, and writes an idle block after an hour of silence.
// Run calls it once a minute; only a test calls it itself.
func (l *Ledger) Look(ctx context.Context) {
	err := l.follow(ctx)
	if err == nil && l.o.Clock.Now().Sub(l.head.Time()) >= idleAfter {
		var e Entry
		if e, err = idleEntry(); err == nil {
			var b *Block
			var ours bool
			// When another copy was first, its block ended the silence.
			if b, ours, err = l.put(ctx, []Entry{e}); ours {
				l.point(ctx, b.N)
			}
		}
	}
	if err == nil {
		l.mark(ctx)
	}
	l.tell(ctx, err)
	switch {
	case errors.Is(err, ErrNewer):
		logx.Event(ctx, "ledger.newer_version")
	case err != nil:
		logx.Event(ctx, "ledger.not_ready")
	}
}

// write puts the calls into the next block that this copy can write, and answers each.
func (l *Ledger) write(ctx context.Context, calls []*call) {
	fail := func(err error) {
		l.tell(ctx, err)
		for _, c := range calls {
			c.answer <- answer{err: err}
		}
	}
	for {
		if err := l.follow(ctx); err != nil {
			fail(err)
			return
		}
		calls = l.judge(calls)
		if len(calls) == 0 {
			l.tell(ctx, nil)
			return
		}
		var entries []Entry
		for _, c := range calls {
			entries = append(entries, c.entries...)
		}
		b, ours, err := l.put(ctx, entries)
		if err != nil {
			fail(err)
			return
		}
		if !ours {
			continue
		}
		hashes := b.hashes()
		for _, c := range calls {
			c.answer <- answer{receipt: b.receipt(hashes, c.entries)}
		}
		l.tell(ctx, nil)
		l.point(ctx, b.N)
		return
	}
}

// judge answers the calls that no longer fit, and gives the others.
func (l *Ledger) judge(calls []*call) []*call {
	calls = slices.DeleteFunc(calls, func(c *call) bool {
		err := c.ctx.Err()
		if err != nil {
			c.answer <- answer{err: err}
		}
		return err != nil
	})
	if len(calls) == 0 {
		return nil
	}
	asked := make([][]Entry, len(calls))
	for i, c := range calls {
		asked[i] = c.entries
	}
	judged := l.o.Judge(asked)
	var out []*call
	for i, c := range calls {
		err := errNotJudged
		if len(judged) == len(calls) {
			err = judged[i]
		}
		if err != nil {
			c.answer <- answer{err: fmt.Errorf("%w: %w", ErrDropped, err)}
			continue
		}
		out = append(out, c)
	}
	return out
}

// follow reads every block that this copy has not seen, and begins the ledger where there is none. After it the head is
// the newest block of the store, and the store is not behind the mark.
func (l *Ledger) follow(ctx context.Context) error {
	for {
		if err := l.read(ctx); err != nil {
			return err
		}
		if l.head.N > 0 {
			return nil
		}
		epoch, err := l.o.Pairs.Newest(ctx)
		if err != nil {
			return unavailable(err)
		}
		signers, err := l.signers(ctx, epoch)
		if err != nil {
			return err
		}
		first, err := firstEntry(signers)
		if err != nil {
			return err
		}
		b, ours, err := l.putAt(ctx, 1, epoch, []Entry{first}, signers)
		if err != nil {
			return err
		}
		if ours {
			logx.Event(ctx, "ledger.begun")
			l.point(ctx, b.N)
		}
	}
}

func (l *Ledger) read(ctx context.Context) error {
	err := l.reads(ctx)
	if err == nil && l.waited {
		// The store was behind, and is not any more. What the caller took from its tables meanwhile may speak of blocks that a
		// restore gave up, also when this ledger read none of them.
		b, err := l.o.Begins(ctx, l.head.Epoch-1)
		if err != nil {
			return err
		}
		if b != nil {
			if _, _, accepted := b.Accepted(); accepted {
				l.restart()
				return errGivenUp
			}
		}
		l.waited = false
	}
	l.waited = l.waited || errors.Is(err, ErrBehind)
	if l.head.N == 0 || !errors.Is(err, ErrBehind) {
		return err
	}
	// What this copy read last may be gone. Then a restore gave it up, or it is a later block that the store lacks and that
	// perhaps nobody else knows.
	head := l.top()
	there, asked := l.holds(ctx, head)
	if asked != nil || there {
		return err
	}
	given, asked := l.o.givenUp(ctx, head)
	if asked != nil {
		return err
	}
	if given {
		l.restart()
		return errGivenUp
	}
	if l.missed != head {
		if l.o.Later.AddLater(ctx, head) == nil {
			l.missed = head
		}
	}
	return err
}

// top gives the head as a mark.
func (l *Ledger) top() domain.Mark {
	return domain.Mark{Epoch: l.head.Epoch, N: l.head.N, Hash: l.hash.String()}
}

func (l *Ledger) reads(ctx context.Context) error {
	// What is known outside is read before the store: a block that it names was in the store by then.
	newest, known, err := l.newest(ctx)
	if err != nil {
		return err
	}
	if err := l.blocks(ctx); err != nil {
		return err
	}
	return l.outside(ctx, newest, known)
}

// blocks reads what is new in the store and compares it with the mark.
func (l *Ledger) blocks(ctx context.Context) error {
	// The mark is read before the store: a block that it names was in the store by then.
	mark, marked, err := l.o.Marks.Mark(ctx)
	if err != nil {
		return unavailable(err)
	}
	if !marked {
		// The row is gone, or was never written: the head is noted at the next look, and not only with the next block.
		l.checked, l.markedAt = domain.Mark{}, time.Time{}
	}
	if l.head.N > 0 {
		if err := l.standing(ctx); err != nil {
			return err
		}
	}
	if l.head.N == 0 && marked {
		// A mark that a restore gave up says nothing of where to begin.
		there, err := l.holds(ctx, mark)
		if err != nil {
			return err
		}
		if !there {
			given, err := l.o.givenUp(ctx, mark)
			if err != nil {
				return err
			}
			marked = !given
		}
	}
	// next is the block to take up: the one after the head, or the one of the mark where a copy begins.
	next := l.head.N + 1
	begin := l.head.N == 0 && marked
	if begin {
		next = mark.N
	}
	err = l.walk(ctx, l.stuck, next-1, func(b *Block) error {
		if begin && b.N == mark.N && b.Hash.String() != mark.Hash {
			return &damaged{b.N, errMarked}
		}
		return l.take(ctx, b)
	})
	if err != nil || !marked {
		return err
	}
	if l.head.N < mark.N {
		err = fmt.Errorf("%w: block %d was marked, and the newest one is %d", ErrBehind, mark.N, l.head.N)
	} else {
		err = l.compare(ctx, mark)
	}
	if !errors.Is(err, ErrBehind) {
		return err
	}
	given, asked := l.o.givenUp(ctx, mark)
	if asked != nil || !given {
		return err
	}
	// The mark of before a restore. The next one replaces it.
	l.checked, l.markedAt = domain.Mark{}, time.Time{}
	return nil
}

// stuck is an object that is no block, and the newest object at that time. While neither changes nothing between them is
// read again for a minute: every caller asks for the newest blocks, and there can be many.
type stuck struct {
	n, last int64
	at      time.Time
}

// walk takes up every block after n.
func (l *Ledger) walk(ctx context.Context, was stuck, n int64, each func(b *Block) error) error {
	now := l.o.Clock.Now()
	if now.Sub(was.at).Abs() >= lookEvery {
		was = stuck{}
	}
	w := walk{r: l.o.Reader, n: n, stuck: was.n}
	if l.head.N > 0 {
		head := l.head
		w.before, w.hash = &head, l.hash
	}
	err := l.o.after(ctx, n, func(found int64) error {
		b, err := w.step(ctx, found)
		if err != nil || b == nil {
			return err
		}
		return each(b)
	})
	l.stuck = stuck{}
	if err != nil || w.why == nil {
		return err
	}
	if w.held[0] == was.n {
		if w.n != was.last {
			return l.walk(ctx, stuck{}, max(l.head.N, n), each)
		}
		l.stuck = was
		return w.why
	}
	l.stuck = stuck{w.held[0], w.n, now}
	return w.why
}

// standing checks that the head is still in the store as it was.
func (l *Ledger) standing(ctx context.Context) error {
	there := false
	stop := errors.New("found")
	err := l.o.after(ctx, l.head.N-1, func(n int64) error {
		there = n == l.head.N
		return stop
	})
	if err != nil && !errors.Is(err, stop) {
		return err
	}
	if !there {
		return fmt.Errorf("%w: block %d is gone", ErrBehind, l.head.N)
	}
	hash, err := l.o.hash(ctx, l.head.N)
	if errors.Is(err, ErrNewer) {
		// This copy has read the block, so the claim is false.
		return &damaged{l.head.N, err}
	}
	if err != nil {
		return err
	}
	if hash != l.hash {
		return &damaged{l.head.N, errors.New("it is not the one that this copy knows")}
	}
	return nil
}

// compare checks that the store still holds the block of the mark.
func (l *Ledger) compare(ctx context.Context, m domain.Mark) error {
	if m == l.checked {
		return nil
	}
	hash := l.hash
	if m.N != l.head.N {
		var err error
		hash, err = l.o.hash(ctx, m.N)
		if errs.Is(err, "not_found") {
			return &damaged{m.N, errMissing}
		}
		if errors.Is(err, ErrNewer) {
			// A block that this copy could read stands above it, so the claim is false.
			return &damaged{m.N, err}
		}
		if err != nil {
			return err
		}
	}
	if hash.String() != m.Hash {
		return &damaged{m.N, errMarked}
	}
	l.checked = m
	return nil
}

func (l *Ledger) take(ctx context.Context, b *Block) error {
	if err := l.inForce(ctx, b); err != nil {
		return err
	}
	if err := l.o.Seen(ctx, b); err != nil {
		return err
	}
	if n := b.Unknown(); n > 0 {
		logx.Event(ctx, "ledger.entries_not_known", logx.Count(n))
	}
	l.head, l.hash, l.signed = b.Header, b.Hash, b.Signed
	return nil
}

// mark notes the head, at most once a minute.
func (l *Ledger) mark(ctx context.Context) {
	now := l.o.Clock.Now()
	m := l.top()
	if m == l.checked || (!l.markedAt.IsZero() && now.Sub(l.markedAt).Abs() < markEvery) {
		return
	}
	if err := l.o.Marks.SetMark(ctx, m); err != nil {
		logx.Event(ctx, "ledger.mark_failed")
		return
	}
	l.markedAt = now
	l.note(ctx)
}

// put writes the next block and reads it back. It gives false when another copy wrote that number first.
func (l *Ledger) put(ctx context.Context, entries []Entry) (*Block, bool, error) {
	signers, err := l.signers(ctx, l.head.Epoch)
	if err != nil {
		return nil, false, err
	}
	return l.putAt(ctx, l.head.N+1, l.head.Epoch, entries, signers)
}

func (l *Ledger) putAt(ctx context.Context, n, epoch int64, entries []Entry, signers []record.Signer) (*Block, bool, error) {
	senders, err := l.o.Senders(entries)
	if err != nil {
		return nil, false, err
	}
	h := Header{At: l.o.Clock.Now().UnixMicro(), Epoch: epoch, N: n, Origin: l.o.Origin, Prev: l.hash,
		Senders: senders, Tenant: l.o.Tenant}
	if l.head.N > 0 {
		switch {
		case h.At < l.head.At:
			h.At, h.Clock = l.head.At, clockHeld
		case h.At-l.head.At > gapAfter.Microseconds():
			h.Clock = clockGap
		}
	}
	data, err := seal(h, entries, signers)
	if err != nil {
		return nil, false, err
	}
	// A block that a reader refuses would stop the ledger for good, so it is read before it is written.
	b, err := l.o.open(ctx, n, data)
	if err == nil && n > 1 {
		err = b.Follows(l.head, l.hash)
	}
	if err != nil {
		if errors.Is(err, ErrUnavailable) {
			return nil, false, err
		}
		// Not wrapped: nothing in the store is damaged.
		return nil, false, fmt.Errorf("ledger: a new block does not pass: %v", err)
	}
	wrote, putErr := l.o.Objects.PutIfAbsent(ctx, Key(n), bytes.NewReader(data), int64(len(data)))
	// The answer to the write can be lost, or be that of a second try. What stands in the store decides.
	back, err := l.o.bytes(ctx, n)
	if err != nil {
		if putErr != nil {
			return nil, false, unavailable(putErr)
		}
		return nil, false, err
	}
	if !bytes.Equal(back, data) {
		if wrote {
			return nil, false, &damaged{n, errors.New("it is not what was written")}
		}
		return nil, false, nil
	}
	if err := l.take(ctx, b); err != nil {
		return nil, false, err
	}
	l.note(ctx)
	l.mark(ctx)
	return b, true, nil
}

// point tells the index of a block. The index also looks by itself, so a failure fails nothing.
func (l *Ledger) point(ctx context.Context, n int64) {
	if err := l.o.Queue.Publish(ctx, indexSubject, queue.Actor{}, map[string]any{"n": n}); err != nil {
		logx.Event(ctx, "ledger.index_not_told")
	}
}

// tell raises the alert for a damaged ledger or for a store that is behind, again each minute while it lasts, and ends
// both when the ledger is whole.
func (l *Ledger) tell(ctx context.Context, err error) {
	var d *damaged
	switch {
	case errors.As(err, &d):
		l.damage.raise(ctx, l.o, DamagedAlert, map[string]any{"n": d.n})
	case errors.Is(err, ErrBehind):
		l.behind.raise(ctx, l.o, BehindAlert, map[string]any{})
	case err == nil:
		l.damage.clear(ctx, l.o, DamagedAlert)
		l.behind.clear(ctx, l.o, BehindAlert)
	}
}

// bell is whether an alert was raised. quiet is true once its end was told, which is also done once after a start: the
// copy that raised it may be gone.
type bell struct {
	at    time.Time
	quiet bool
}

func (b *bell) raise(ctx context.Context, o Options, key string, data map[string]any) {
	now := o.Clock.Now()
	if !b.at.IsZero() && now.Sub(b.at).Abs() < lookEvery {
		return
	}
	if o.Alerts.Raise(ctx, key, data) == nil {
		b.at, b.quiet = now, false
	}
}

func (b *bell) clear(ctx context.Context, o Options, key string) {
	if !b.quiet && o.Alerts.Clear(ctx, key) == nil {
		b.at, b.quiet = time.Time{}, true
	}
}
