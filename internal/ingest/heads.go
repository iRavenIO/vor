package ingest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/segment"
)

const (
	// UnreadableAlert is raised while an old block that is needed for the head of a stream cannot be read.
	UnreadableAlert = "vor.ledger.unreadable"

	headLife = 30 * 24 * time.Hour
	// headFor is how long a request waits for the reading of old blocks. What was read stays, so the next one waits less.
	headFor = 20 * time.Second
	// readAgain is the time between two tries to read a block.
	readAgain = 10 * time.Second
)

var (
	errUnclear = errors.New("the ledger does not say clearly where the stream stands")
	errOwn     = errors.New("the segment is not one of its stream or its sender")
)

type streamID struct{ device, stream string }

// head is the newest record of a stream that the ledger holds. The zero head is that of a stream with none.
type head struct {
	seq   int64
	hash  record.Hash
	block int64
	// unclear is set after an entry that cannot be read or does not follow the one before it, and closed after a tombstone.
	unclear, closed bool
	// loose is set when a tombstone is the first that is known of a stream: the entry after it may have any number.
	loose bool
	// saved tells that the cache has it.
	saved bool
	// forked is set after an entry fork: the sender showed another record for the place forkSeq, which is held with the
	// hash forkHeld. The stream takes nothing more.
	forked   bool
	forkSeq  int64
	forkHeld record.Hash
}

func (h head) usable() error {
	if h.closed {
		return errs.New("stream_deleted")
	}
	if h.forked {
		return errs.New("stream_fork", map[string]any{"seq": h.forkSeq, "held": h.forkHeld.String()})
	}
	if h.unclear {
		return errUnclear
	}
	return nil
}

// stretch is what the entry of a segment says of its stream. Members that this version does not know are no fault.
type stretch struct {
	first, last int64
	head        record.Hash
	ok          bool
}

func stretchOf(e ledger.Entry) (streamID, stretch) {
	text := func(name string) string { t, _ := e.Value.Get(name).Text(); return t }
	first, one := e.Value.Get("first").Whole()
	last, two := e.Value.Get("last").Whole()
	hash, three := record.ParseHash(text("head"))
	return streamID{text("device_id"), text("stream")}, stretch{first, last, hash, one && two && three && first >= 1 && last >= first}
}

// headsOf gives the heads of the streams that a block names. before gives what is known from the blocks below it. cuts are
// the tombstones of streams whose head nobody knows yet, by the last record that they end: an older block tells whether
// that was the head.
func headsOf(ctx context.Context, b *ledger.Block, before func(id streamID) (head, bool)) (out map[streamID]head, cuts map[streamID]int64) {
	out, cuts = map[streamID]head{}, map[streamID]int64{}
	for _, e := range b.Entries {
		if e.Kind != ledger.KindSegment && e.Kind != ledger.KindTombstone && e.Kind != ledger.KindFork {
			continue
		}
		id, s := stretchOf(e)
		is, known := out[id]
		if !known {
			is, known = before(id)
		}
		switch {
		case e.Kind == ledger.KindFork:
			// What is held stays as it is. Where the stream stood is not needed again: it takes nothing more.
			text, _ := e.Value.Get("held").Text()
			is.forked, is.saved = true, false
			is.forkSeq, _ = e.Value.Get("seq").Whole()
			is.forkHeld, _ = record.ParseHash(text)
		case e.Kind == ledger.KindTombstone && byAge(e):
			// The stream goes on after an end by age, also when every record of it ended.
			if !known {
				continue
			}
		case e.Kind == ledger.KindTombstone:
			// A tombstone up to the head ends the stream. One over its first records leaves the rest as it stands.
			// One that names no last record is taken as the end of all of it.
			last, named := e.Value.Get("last").Whole()
			if named && !known {
				cuts[id] = max(cuts[id], last)
				continue
			}
			if !named || is.unclear || last >= is.seq {
				is.closed, is.saved, is.loose = true, false, is.loose || !known
			}
		case !s.ok || is.unclear || (known && !is.loose && s.first != is.seq+1):
			logx.Event(ctx, "heads.entry_unclear")
			is = head{unclear: true}
		default:
			is = head{seq: s.last, hash: s.head, block: b.N}
		}
		out[id] = is
	}
	return out, cuts
}

// heads holds the head of every stream that the blocks after low, up to top, name. It begins with the first block that this
// copy sees and grows at both ends: above with each new block, and below when somebody asks for a stream that it lacks.
// It has a top of its own: the state of the senders can begin further up, with the tables.
type heads struct {
	chain Chain
	kick  chan struct{}

	mu       sync.Mutex
	begun    bool
	low, top int64
	// lowHash is what block low must have, and topHash what block top has.
	lowHash, topHash record.Hash
	epoch            int64
	streams          map[streamID]head
	// cuts are the tombstones that were met before the head of their stream was known, by the last record that they end.
	cuts map[streamID]int64
	// want is the lowest block that somebody needs. moved is closed when low goes down.
	want  int64
	moved chan struct{}
}

func newHeads(c Chain) *heads {
	return &heads{chain: c, kick: make(chan struct{}, 1), streams: map[streamID]head{}, cuts: map[streamID]int64{}, want: math.MaxInt64, moved: make(chan struct{})}
}

// see takes up a block at the top. One that is there already changes nothing.
func (h *heads) see(ctx context.Context, b *ledger.Block) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	switch {
	case !h.begun:
		h.begun, h.low, h.lowHash = true, b.N-1, b.Prev
	case b.N <= h.top:
		return nil
	case b.N != h.top+1:
		return fmt.Errorf("heads: block %d does not follow block %d", b.N, h.top)
	}
	found, cuts := headsOf(ctx, b, func(id streamID) (head, bool) { is, ok := h.streams[id]; return is, ok })
	maps.Copy(h.streams, found)
	h.cut(cuts)
	h.top, h.topHash, h.epoch = b.N, b.Hash, b.Epoch
	return nil
}

// below takes up the block under the lowest one.
func (h *heads) below(ctx context.Context) error {
	h.mu.Lock()
	n, hash := h.low, h.lowHash
	h.mu.Unlock()
	b, err := h.chain.Block(ctx, n)
	if err != nil {
		return err
	}
	if b.Hash != hash {
		return fmt.Errorf("%w: block %d is not the one that the next names", ledger.ErrBehind, n)
	}
	found, cuts := headsOf(ctx, b, func(streamID) (head, bool) { return head{}, false })
	h.mu.Lock()
	defer h.mu.Unlock()
	h.cut(cuts)
	for id, is := range found {
		if _, newer := h.streams[id]; !newer {
			h.streams[id] = h.closedBy(id, is)
		}
	}
	h.low, h.lowHash = n-1, b.Prev
	close(h.moved)
	h.moved = make(chan struct{})
	return nil
}

// byAge tells whether a tombstone ends records for their age alone.
func byAge(e ledger.Entry) bool {
	cause, _ := e.Value.Get("cause").Text()
	return cause == domain.CauseRetention
}

// cut notes tombstones of streams whose head is not known. It is called with the lock.
func (h *heads) cut(cuts map[streamID]int64) {
	for id, last := range cuts {
		h.cuts[id] = max(h.cuts[id], last)
	}
}

// closedBy gives a head from an older block as a tombstone above it leaves it. It is called with the lock.
func (h *heads) closedBy(id streamID, is head) head {
	if last, ok := h.cuts[id]; ok && last >= is.seq {
		is.closed, is.saved = true, false
	}
	return is
}

func (h *heads) wanted() (int64, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.low, h.begun && h.low > 0 && h.low >= h.want
}

// wait gives the head of a stream from the window, and else reads down until block down is in it. It gives false when none of
// these blocks names the stream.
func (h *heads) wait(ctx context.Context, id streamID, down int64) (head, bool, error) {
	for {
		h.mu.Lock()
		is, ok := h.streams[id]
		if ok || (h.begun && h.low < down) {
			h.mu.Unlock()
			return is, ok, nil
		}
		h.want = min(h.want, down)
		moved := h.moved
		h.mu.Unlock()
		select {
		case h.kick <- struct{}{}:
		default:
		}
		select {
		case <-moved:
		case <-ctx.Done():
			return head{}, false, ctx.Err()
		}
	}
}

// judge tells whether the segments of a call fit the senders and the heads, those of the calls before it included. It gives
// the heads after the call. It is asked in the ledger's goroutine and reads no store.
func (h *heads) judge(now state, before map[streamID]head, entries []ledger.Entry, at int64) (map[streamID]head, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	after := map[streamID]head{}
	// stand gives where a stream stands after the entries before this one.
	stand := func(id streamID) (head, bool) {
		if last, known := after[id]; known {
			return last, true
		}
		if last, known := before[id]; known {
			return last, true
		}
		last, known := h.streams[id]
		return last, known
	}
	for _, e := range entries {
		if e.Kind != ledger.KindSegment && e.Kind != ledger.KindFork && e.Kind != ledger.KindTombstone {
			continue
		}
		text := func(name string) string { t, _ := e.Value.Get(name).Text(); return t }
		id, s := stretchOf(e)
		is, there := now.device(id.device)
		if e.Kind == ledger.KindTombstone && id.stream == "" {
			if endedNote(e) == "" && text("ref") == "" {
				return nil, errMoved // it ends nothing
			}
			continue // a tombstone of a person or of a note names no stream
		}
		if e.Kind == ledger.KindTombstone {
			// A tombstone ends a stream as it stands, or its first records only, whatever became of the sender. That the
			// place it names is one of the stream is for the rules to ask: they have all of its segments.
			if !there || !s.ok {
				return nil, errMoved
			}
			last, known := stand(id)
			if !known && (!h.begun || h.low >= is.Block) {
				return nil, errNotReady
			}
			behind := last.seq > 0 && (s.last > last.seq || (s.last == last.seq && s.head != last.hash))
			if !known || last.unclear || last.closed || s.first != 1 || behind {
				return nil, errMoved
			}
			if s.last >= last.seq && !byAge(e) {
				last.closed, last.saved = true, false
			}
			after[id] = last
			continue
		}
		class := text("class")
		if class == "" {
			class = domain.DefaultClass
		}
		place := id.device + "/" + id.stream + "/"
		fork := e.Kind == ledger.KindFork
		switch {
		case fork && !strings.HasPrefix(text("object"), "fork/"+place):
			return nil, errOwn
		case !fork && (!s.ok || !strings.HasPrefix(text("object"), "seg/"+place) || !strings.HasPrefix(text("key"), "key/"+place)):
			return nil, errOwn
		}
		// A sender of which one stream forked still sends its other streams.
		if !there || (is.State != domain.SenderActive && is.State != domain.SenderForked) || (!fork && is.ClassAt(at) != class) {
			return nil, errMoved
		}
		last, known := stand(id)
		if !known && (!h.begun || h.low >= is.Block) {
			return nil, errNotReady // an older block may name the stream
		}
		if err := last.usable(); err != nil {
			return nil, err
		}
		if fork {
			// A fork is of a place that is held, and a stream has one entry of it.
			seq, _ := e.Value.Get("seq").Whole()
			held, ok := record.ParseHash(text("held"))
			if !ok || seq < 1 || seq > last.seq || (seq == last.seq && held != last.hash) {
				return nil, errMoved
			}
			last.forked, last.forkSeq, last.forkHeld, last.saved = true, seq, held, false
			after[id] = last
			continue
		}
		if s.first != last.seq+1 {
			return nil, errMoved
		}
		after[id] = head{seq: s.last, hash: s.head}
	}
	return after, nil
}

// ReadBack reads the older blocks that somebody asks for, until ctx ends. It belongs to no request, so that what one waited
// for is there for the next.
func (r *Registry) ReadBack(ctx context.Context) {
	h := r.heads
	for {
		n, more := h.wanted()
		if !more {
			// Nothing that is needed is unreadable now. A copy that raised the alert may be gone, so it is also ended after a
			// start. An end that did not get through is told again.
			var again <-chan time.Time
			if err := r.unreadable.set(ctx, r.o, nil); err != nil {
				logx.Event(ctx, "heads.alert_not_told")
				again = time.After(readAgain)
			}
			select {
			case <-ctx.Done():
				return
			case <-h.kick:
			case <-again:
			}
			continue
		}
		err := h.below(ctx)
		if ctx.Err() != nil {
			return
		}
		var data map[string]any
		if errors.Is(err, ledger.ErrBehind) || errors.Is(err, ledger.ErrNewer) || errs.Is(err, "not_found") {
			data = map[string]any{"n": n}
		}
		if err == nil || data != nil {
			if err := r.unreadable.set(ctx, r.o, data); err != nil {
				logx.Event(ctx, "heads.alert_not_told")
			}
		}
		if err != nil {
			logx.Event(ctx, "heads.block_not_read")
			select {
			case <-ctx.Done():
				return
			case <-time.After(readAgain):
			}
		}
	}
}

// head gives the head of a stream after the newest block that this copy has read. The cache only spares the reading: the
// ledger says what the head is.
func (s *Service) head(ctx context.Context, is domain.Sender, stream string) (head, error) {
	ctx, cancel := context.WithTimeout(ctx, headFor)
	defer cancel()
	h, id := s.Registry.heads, streamID{is.DeviceID, stream}
	// This asks for nothing: only what the window has is taken before the cache is looked at.
	out, found, all := h.look(id, is.Block)
	if !found && !all {
		at, ok := s.hinted(ctx, id, is)
		if !ok {
			at, ok = s.indexed(ctx, id)
		}
		if ok {
			var err error
			if out, found, err = h.wait(ctx, id, at.Upto+1); err != nil {
				return head{}, err
			}
			if !found {
				if out, found = s.confirm(ctx, id, at); found && at.unsigned {
					found = s.newest(ctx, id, out)
				}
				if found {
					out = h.add(id, out)
				}
			}
		}
		if !found {
			var err error
			if out, found, err = h.wait(ctx, id, is.Block); err != nil {
				return head{}, err
			}
		}
	}
	if !found {
		return head{}, nil
	}
	if err := out.usable(); err != nil {
		return out, err
	}
	s.save(ctx, id, out)
	return out, nil
}

// look gives what the window has. all is true when no older block can name the stream.
func (h *heads) look(id streamID, enrolled int64) (is head, found, all bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	is, found = h.streams[id]
	return is, found, h.begun && h.low < enrolled
}

// add takes a head from below the window, unless a newer one came in.
func (h *heads) add(id streamID, is head) head {
	h.mu.Lock()
	defer h.mu.Unlock()
	if newer, ok := h.streams[id]; ok {
		return newer
	}
	h.streams[id] = h.closedBy(id, is)
	return h.streams[id]
}

func (h *heads) newest() (n int64, hash record.Hash, epoch int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.top, h.topHash, h.epoch
}

// hinted gives the hint of a stream when it is about blocks that this copy has read.
func (s *Service) hinted(ctx context.Context, id streamID, is domain.Sender) (hint, bool) {
	top, _, epoch := s.Registry.heads.newest()
	at, ok := s.Hints.read(ctx, epoch, id, is)
	if !ok {
		return hint{}, false
	}
	if at.Upto > top {
		// Another copy may have written a block since this one looked.
		if s.Ledger.Follow(ctx) != nil {
			return hint{}, false
		}
		top, _, _ = s.Registry.heads.newest()
	}
	return at, at.Upto <= top
}

// Index tells which is the newest block with an entry that names a stream. *store.Index is one.
type Index interface {
	Newest(ctx context.Context, device, stream string) (block, reached int64, found bool, err error)
	// Held gives the first 16 bytes of the hash of each record from first to last that the index has, by its sequence, and
	// how far the index has reached.
	Held(ctx context.Context, device, stream string, first, last int64) (hashes map[int64][16]byte, reached int64, err error)
	// Covering gives the block and the object of the segment that holds a record.
	Covering(ctx context.Context, device, stream string, seq int64) (block int64, object string, found bool, err error)
}

// indexed gives what the index knows of a stream as a hint: the newest block with an entry that names it, and how far the
// index has reached. The blocks above that are read as for any hint. An index that does not answer, knows nothing of the stream or
// is ahead of this copy gives none, and the ledger is read instead.
func (s *Service) indexed(ctx context.Context, id streamID) (hint, bool) {
	if s.Index == nil {
		return hint{}, false
	}
	block, reached, found, err := s.Index.Newest(ctx, id.device, id.stream)
	top, _, _ := s.Registry.heads.newest()
	if err != nil || !found || block < 1 || block > reached || reached > top {
		return hint{}, false
	}
	return hint{Block: block, Upto: reached, unsigned: true}, true
}

// newest tells whether the object store holds no segment of the stream above a head. The index can be old or wrong, and
// nobody signs it, so what it points to counts only when the store has nothing newer. A segment that the ledger never
// took can stand there too: the ledger is then read, which costs time and nothing else.
func (s *Service) newest(ctx context.Context, id streamID, is head) bool {
	beyond, err := s.Segments.Beyond(ctx, segment.Stream{Device: id.device, ID: id.stream}, is.seq)
	return err == nil && !beyond
}

// confirm reads the head that the hint points to from the ledger. It gives false when the ledger does not bear it out, and
// when a block cannot be read: ReadBack then meets the same block, and tells of it. A hint of the index names no hash of
// a block: the block of the segment alone is read, and it says the head or it does not.
func (s *Service) confirm(ctx context.Context, id streamID, at hint) (head, bool) {
	chain := s.Registry.heads.chain
	var b *ledger.Block
	var err error
	if !at.unsigned {
		if b, err = chain.Block(ctx, at.Upto); err != nil || b.Hash.String() != at.Hash {
			return head{}, false
		}
	}
	if b == nil || at.Block != at.Upto {
		if b, err = chain.Block(ctx, at.Block); err != nil {
			return head{}, false
		}
	}
	found, _ := headsOf(ctx, b, func(streamID) (head, bool) { return head{}, false })
	is, ok := found[id]
	return is, ok && is.usable() == nil
}

// save notes a head in the cache. When that fails, a later start reads more of the ledger, and nothing else is lost.
func (s *Service) save(ctx context.Context, id streamID, is head) {
	h := s.Registry.heads
	h.mu.Lock()
	at, epoch := hint{Block: is.block, Upto: h.top, Hash: h.topHash.String()}, h.epoch
	due := h.streams[id] == is && !is.saved
	h.mu.Unlock()
	if !due {
		return
	}
	if err := s.Hints.write(ctx, epoch, id, at); err != nil {
		logx.Event(ctx, "heads.not_cached")
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.streams[id] == is {
		is.saved = true
		h.streams[id] = is
	}
}

// Head is where a stream stands. Seq is 0 for one of which nothing is held.
type Head struct {
	Stream string
	Seq    int64
	Hash   record.Hash
	Block  int64
	// Waiting is how far the records reach that wait for a seal, by the names of their segments, or 0 when none waits.
	Waiting int64
	// Forked says that the sender showed a second history for the stream: it takes nothing more.
	Forked bool
	// Deleted says that a tombstone ended the stream: it takes nothing more, and nothing of it is given out.
	Deleted bool
}

// Heads gives the heads of streams of a sender of the caller, and the number and the hash of a block. No head is older than
// that block, and one can be newer.
func (s *Service) Heads(ctx context.Context, by caller, device string, streams []string, known []byte) ([]Head, int64, record.Hash, error) {
	if !s.Again.Ready() {
		return nil, 0, record.Hash{}, errNotReady
	}
	is, err := s.Own(ctx, by, device)
	if err != nil {
		return nil, 0, record.Hash{}, err
	}
	if known != nil {
		if err := s.Ledger.Known(ctx, known); err != nil {
			return nil, 0, record.Hash{}, err
		}
	}
	n, hash, _ := s.Registry.heads.newest()
	waits, err := s.Segments.Waiting(ctx, is.DeviceID)
	if err != nil {
		return nil, 0, record.Hash{}, s.away(ctx, err)
	}
	var out []Head
	for _, stream := range streams {
		h, err := s.head(ctx, is, stream)
		if known := (*errs.Error)(nil); errors.As(err, &known) && known.Code == "stream_fork" {
			// The other streams of the sender go on, so one that forked does not hide them.
			out = append(out, Head{Stream: stream, Forked: true})
			continue
		}
		if errs.Is(err, "stream_deleted") {
			out = append(out, Head{Stream: stream, Deleted: true})
			continue
		}
		if err != nil {
			return nil, 0, record.Hash{}, err
		}
		out = append(out, Head{Stream: stream, Seq: h.seq, Hash: h.hash, Block: h.block, Waiting: waitingTo(above(waits[stream], h.seq), h.seq)})
	}
	return out, n, hash, nil
}
