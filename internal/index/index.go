// Package index builds the index of Vör from the ledger and the segments. The truth stays in the object store: the
// index can be thrown away and built again, and nothing ever decides from it whether an object may be removed.
package index

import (
	"context"
	"errors"
	"regexp"
	"sync"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/event"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/segment"
)

const (
	// BehindAlert is raised while the index is more than behindAfter behind the ledger.
	BehindAlert = "vor.index.behind"
	behindAfter = 5 * time.Minute
	// sweepEvery is how often the blocks above the highest indexed one are read without being asked.
	sweepEvery = time.Minute
	// Command is the subject of the command to index: {"v", "n"}, a block that was written.
	Command = "odin.cmd.vor.index"
	// CommandForm is the number of the form of that command.
	CommandForm = 1
)

// Chain reads the blocks. ledger.Reader is one.
type Chain interface {
	Blocks(ctx context.Context, n int64, each func(b *ledger.Block) error) error
}

// Segments opens a segment. *segment.Store is one.
type Segments interface {
	Read(ctx context.Context, s segment.Stream, object, keyName string) (segment.Content, error)
}

// Rows is the index. *store.Index is one.
type Rows interface {
	Reached(ctx context.Context) (int64, error)
	Write(ctx context.Context, b domain.IndexedBlock) error
	Empty(ctx context.Context) error
	// Findings gives what does not fit of a kind, among the events that Vör took between two times, with the least run first. It
	// gives at most most.
	Findings(ctx context.Context, kind string, from, to time.Time, most int) ([]domain.Finding, error)
}

// Owners tells the reference of the owner of a sender that an older block enrolled.
type Owners interface {
	Owner(ctx context.Context, device string) (string, error)
}

// Options are what an indexer is made of. Alerts may be nil.
type Options struct {
	Chain    Chain
	Segments Segments
	Rows     Rows
	Owners   Owners
	Alerts   ledger.Alerts
	Clock    clock.Clock
}

// Indexer brings the index up to the ledger.
type Indexer struct {
	o Options

	// mu lets one sweep run at a time.
	mu sync.Mutex
	// owners are the owners of the senders that the blocks of this run enrolled.
	owners map[string]string
	// since is when a sweep first left blocks behind, and raised whether the alert stands.
	since  time.Time
	raised bool
	// unread counts the segments whose records could not be indexed because the object does not open.
	unread int64
	// unknown counts the members of events that their form does not name.
	unknown int64
	// looked is when the events of runs were compared last, and found has what was found then, by the kind.
	looked time.Time
	found  map[string][]domain.Finding
}

// New makes an indexer.
func New(o Options) *Indexer { return &Indexer{o: o, owners: map[string]string{}} }

// word is a value of a closed list: a short word. What is no such word is left out of the index, so that no column can
// hold what somebody typed.
var word = regexp.MustCompile(`^[a-z][a-z0-9_.-]{0,31}$`)

func closed(v record.Value) string {
	text, _ := v.Text()
	if !word.MatchString(text) {
		return ""
	}
	return text
}

// dotted is the name of an act of a service, as the record contract has it. A longer one is left out of the index.
var dotted = regexp.MustCompile(`^[a-z0-9_-]+(\.[a-z0-9_-]+)*$`)

const longestAct = 64

// described gives the columns of a record. Of a service's own act the kind is its name, and the origin says whose word it is:
// that of the service, or a relayed one.
func described(r record.Record) (kind, origin, outcome string) {
	if schema, _ := r.Get("schema").Text(); schema != record.SchemaService {
		return closed(r.Get("kind")), closed(r.Get("origin")), closed(r.Get("outcome"))
	}
	if act, _ := r.Get("action").Text(); len(act) <= longestAct && dotted.MatchString(act) {
		kind = act
	}
	return kind, closed(r.Get("trust")), closed(r.Get("outcome"))
}

func text(v record.Value, name string) string { t, _ := v.Get(name).Text(); return t }

func whole(v record.Value, name string) int64 { n, _ := v.Get(name).Whole(); return n }

// gone tells whether a segment is as good as not there for the index: its key was destroyed, or the object does not open.
// The entry is indexed then, and its records are not. A segment of a newer version is not gone: the block waits for a
// copy that can read it.
func gone(err error) bool {
	return errors.Is(err, segment.ErrKeyGone) || errors.Is(err, segment.ErrMissing) || errors.Is(err, segment.ErrDamaged) ||
		errors.Is(err, segment.ErrRefused)
}

// owner gives the owner of a sender: from the blocks that this indexer read, or from the tables.
func (x *Indexer) owner(ctx context.Context, device string) (string, error) {
	if is, ok := x.owners[device]; ok {
		return is, nil
	}
	is, err := x.o.Owners.Owner(ctx, device)
	if err != nil {
		return "", err
	}
	x.owners[device] = is
	return is, nil
}

// read makes the rows of one block. From a record it takes the time, the kind, the origin and the outcome, as go/record
// gives them, and nothing else. A record without them is indexed by its sequence and its hash alone.
func (x *Indexer) read(ctx context.Context, b *ledger.Block) (domain.IndexedBlock, error) {
	out := domain.IndexedBlock{N: b.N, At: b.At}
	for i, e := range b.Entries {
		device, stream := text(e.Value, "device_id"), text(e.Value, "stream")
		out.Entries = append(out.Entries, domain.IndexedEntry{I: i, Kind: closed(record.TextValue(e.Kind)), Sender: device, Stream: stream})
		if !e.Known() {
			continue
		}
		switch e.Kind {
		case ledger.KindAccess:
			by := e.Value.Get("by")
			out.Accesses = append(out.Accesses, domain.IndexedAccess{I: i, ID: text(e.Value, "id"), What: text(e.Value, "what"), Sender: device,
				Stream: stream, Ref: text(by, "ref"), For: text(by, "for")})
		case ledger.KindSender:
			if owner := text(e.Value, "owner"); owner != "" {
				x.owners[device] = owner
			}
		case ledger.KindTombstone:
			// A tombstone of a person names no stream.
			if stream != "" {
				out.Ended = append(out.Ended, domain.IndexedEnd{Sender: device, Stream: stream, Last: whole(e.Value, "last"),
					Open: text(e.Value, "cause") == domain.CauseRetention})
			}
		case ledger.KindSegment:
			ahead, _ := e.Value.Get("ahead").Bool()
			s := domain.IndexedSegment{Sender: device, Stream: stream, First: whole(e.Value, "first"), Last: whole(e.Value, "last"),
				Head: text(e.Value, "head"), Object: text(e.Value, "object"), ObjectHash: text(e.Value, "object_hash"),
				PlainHash: text(e.Value, "plain_hash"), Key: text(e.Value, "key"), SealSeq: whole(e.Value, "seal_seq"),
				SealTs: whole(e.Value, "seal_ts"), Ahead: ahead, Class: text(e.Value, "class")}
			if s.Class == "" {
				s.Class = domain.DefaultClass
			}
			out.Segments = append(out.Segments, s)
			owner, err := x.owner(ctx, device)
			if err != nil {
				return out, err
			}
			content, err := x.o.Segments.Read(ctx, segment.Stream{Owner: owner, Device: device, ID: stream}, s.Object, s.Key)
			if gone(err) {
				x.unread++
				logx.Event(ctx, "index.segment_not_read", logx.ErrorKind("segment"))
				continue
			}
			if err != nil {
				return out, err
			}
			for j, line := range content.Records {
				row := domain.IndexedRecord{Sender: device, Stream: stream, Seq: content.First + int64(j)}
				hash := record.HashOf(line)
				copy(row.Hash16[:], hash[:])
				if r, err := record.Read(line); err == nil {
					row.Ts, _ = r.Get("ts").Whole()
					row.Kind, row.Origin, row.Outcome = described(r)
					if done, ok := event.ReadAct(r); ok {
						x.unknown += int64(done.Unknown)
						out.Acts = append(out.Acts, domain.IndexedAct{Sender: device, Stream: stream, Seq: row.Seq, Ts: row.Ts, Done: done})
					}
					if part, ok := event.ReadPart(r); ok {
						x.unknown += int64(part.Unknown)
						out.Parts = append(out.Parts, domain.IndexedPart{Sender: device, Stream: stream, Seq: row.Seq, Ts: row.Ts, Part: part})
					}
				} else if entry, err := record.Parse(line, record.MaxLine); err == nil && stream == record.StreamInstall {
					// An entry of the installation log is kept as its body.
					row.Ts, _ = entry.Get("ts").Whole()
					row.Kind = closed(entry.Get("kind"))
				}
				out.Records = append(out.Records, row)
			}
		}
	}
	return out, nil
}

// Sweep indexes every block above the highest indexed one, in order. Indexing a block twice has the effect of once. It
// keeps the alert as the index stands: raised after five minutes with blocks left behind, ended when none is.
func (x *Indexer) Sweep(ctx context.Context) error {
	x.mu.Lock()
	defer x.mu.Unlock()
	err := x.sweep(ctx)
	if ctx.Err() != nil || errors.Is(err, domain.ErrNoIndex) {
		return err // without a trace store there is no index, and nothing is behind
	}
	x.told(ctx, err)
	if err == nil {
		x.compare(ctx)
	}
	return err
}

func (x *Indexer) sweep(ctx context.Context) error {
	reached, err := x.o.Rows.Reached(ctx)
	if err != nil {
		return err
	}
	return x.o.Chain.Blocks(ctx, reached, func(b *ledger.Block) error {
		rows, err := x.read(ctx, b)
		if err != nil {
			return err
		}
		return x.o.Rows.Write(ctx, rows)
	})
}

func (x *Indexer) told(ctx context.Context, err error) {
	now := x.o.Clock.Now()
	if err == nil {
		x.since = time.Time{}
		if x.raised && x.o.Alerts != nil {
			if x.o.Alerts.Clear(ctx, BehindAlert) != nil {
				logx.Event(ctx, "index.alert_not_told")
				return
			}
		}
		x.raised = false
		return
	}
	logx.Event(ctx, "index.behind", logx.ErrorKind("index"))
	if x.since.IsZero() {
		x.since = now
	}
	if !x.raised && now.Sub(x.since) >= behindAfter && x.o.Alerts != nil {
		if x.o.Alerts.Raise(ctx, BehindAlert, map[string]any{"since": x.since.UTC().Format(time.RFC3339)}) != nil {
			logx.Event(ctx, "index.alert_not_told")
			return
		}
		x.raised = true
	}
}

// Unread is how many segments this indexer met whose records it could not index, since its start.
func (x *Indexer) Unread() float64 {
	x.mu.Lock()
	defer x.mu.Unlock()
	return float64(x.unread)
}

// UnknownMembers is how many members of events this indexer met that their form does not name, since its start.
func (x *Indexer) UnknownMembers() float64 {
	x.mu.Lock()
	defer x.mu.Unlock()
	return float64(x.unknown)
}

// Run sweeps at once, each minute and when kick says that a block was written, until ctx ends.
func (x *Indexer) Run(ctx context.Context, kick <-chan struct{}) {
	tick := time.NewTicker(sweepEvery)
	defer tick.Stop()
	for {
		_ = x.Sweep(ctx)
		select {
		case <-ctx.Done():
			return
		case <-kick:
		case <-tick.C:
		}
	}
}

// Reindex empties the tables and builds them again from the first block.
func (x *Indexer) Reindex(ctx context.Context) error {
	x.mu.Lock()
	defer x.mu.Unlock()
	if err := x.o.Rows.Empty(ctx); err != nil {
		return err
	}
	x.owners = map[string]string{}
	return x.sweep(ctx)
}
