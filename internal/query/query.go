// Package query reads what Vör holds: the senders, the streams, the records and the ledger. It writes nothing.
package query

import (
	"context"
	"errors"
	"github.com/iRavenIO/odin/pkg/clock"
	"regexp"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/note"
	"github.com/iRavenIO/vor/internal/segment"
)

func init() {
	errs.Register("note_differs", 409, "The note is not the one that its entry in the ledger names. Nothing of it is given out.")
	errs.Register("verify_too_large", 413, "The stream has more records than one check goes over.")
}

// Senders are the tables of the senders.
type Senders interface {
	List(ctx context.Context, state, owner, after string, limit int) ([]domain.Listed, error)
	One(ctx context.Context, id string) (domain.Listed, bool, error)
	IDs(ctx context.Context, devices []string) (map[string]string, error)
}

// Index is the index of the ledger.
type Index interface {
	Streams(ctx context.Context, device, state string, from, to int64, afterDevice, afterStream string, limit int) ([]domain.Stream, error)
	Stream(ctx context.Context, device, stream string) (domain.StreamHead, bool, error)
	Records(ctx context.Context, device, stream string, from int64, kind string, limit int) ([]domain.Held, error)
	Stretches(ctx context.Context, device, stream string, first, last int64) ([]domain.Stretch, error)
	Counts(ctx context.Context, device string) (domain.Counts, error)
}

// Segments opens the sealed segments.
type Segments interface {
	Read(ctx context.Context, s segment.Stream, object, keyName string) (segment.Content, error)
}

// Chain reads the blocks of the ledger.
type Chain interface {
	Blocks(ctx context.Context, n int64, each func(b *ledger.Block) error) error
	Block(ctx context.Context, n int64) (*ledger.Block, error)
}

// Marks says which block the ledger had written last, as far as the tables know.
type Marks interface {
	Mark(ctx context.Context) (domain.Mark, bool, error)
}

// Exports makes exports and gives them out. *export.Service is one.
type Exports interface {
	Ask(ctx context.Context, by credential.Caller, sender, stream string, whole bool) (domain.Export, error)
	AskEvidence(ctx context.Context, by credential.Caller, asked domain.EvidenceAsked) (domain.Export, error)
	One(ctx context.Context, id string) (domain.Export, []ExportFile, error)
	RemoveAt(e domain.Export) int64
}

// ExportFile is a file of an export with the address where it can be fetched for a while.
type ExportFile struct {
	domain.ExportFile
	URL string
}

// Service answers the read routes. Exports may be nil, and then the routes of the exports answer that a store is away.
type Service struct {
	Exports  Exports
	Senders  Senders
	Index    Index
	Segments Segments
	Chain    Chain
	Marks    Marks
	// Deletions says which streams a tombstone ended. Nothing of such a stream is given out.
	Deletions Deletions
	// Notes says which entry names a note, and Texts opens the note.
	Notes Notes
	Texts Texts
	// Holds says where the entries of the holds lie.
	Holds Holds
	// Classes says where the entries of the retention classes lie.
	Classes Classes
	// Reviews are the rows of the reviews.
	Reviews Reviews
	// Accesses says where the entries of the reads lie.
	Accesses Accesses
	// Commands has the ledger note a read before anything is handed out. Without it nothing of a record is.
	Commands Commands
	// TraceWithin is how long a read waits for its entry, and 0 for the time that the README names.
	TraceWithin time.Duration
	// Erased says when the openings of an erased person were gone, and CopyDays how long a copy of the store is kept.
	Erased   Erased
	CopyDays func() int64
	// Sessions remembers which sessions of auditors the ledger has. Without it no auditor is served.
	Sessions Sessions
	Clock    clock.Clock
}

// Notes are the rows of the notes. *store.Notes is one.
type Notes interface {
	One(ctx context.Context, id string) (domain.Note, bool, error)
}

// Erased are the rows of the erased persons. *store.Persons is one.
type Erased interface {
	Gone(ctx context.Context, ref string) (time.Time, error)
}

// Texts opens notes. *note.Reader is one.
type Texts interface {
	Read(ctx context.Context, id string) (note.Read, error)
}

// Deletions are the rows of the tombstones. *store.Deletions is one.
type Deletions interface {
	Of(ctx context.Context, device, stream string) ([]domain.Deletion, error)
}

// word is the form of a kind of a record and of a state.
var word = regexp.MustCompile(`^[a-z0-9_-][a-z0-9_.-]{0,63}$`)

// away is the answer while a store does not answer. No error text goes into the log: it could name what was asked.
func away(ctx context.Context, store string, err error) error {
	if errors.Is(err, context.Canceled) {
		return err
	}
	logx.Event(ctx, "query.store_away", logx.ErrorKind(logx.Word(store)))
	return errs.New("store_unavailable", map[string]any{"store": store})
}

// Sender gives one sender, with what it has sent when the index answers.
func (s *Service) Sender(ctx context.Context, id string) (domain.Listed, *domain.Counts, error) {
	is, found, err := s.Senders.One(ctx, id)
	if err != nil {
		return is, nil, away(ctx, "database", err)
	}
	if !found {
		return is, nil, errs.New("sender_not_found")
	}
	counts, err := s.Index.Counts(ctx, is.DeviceID)
	if err != nil {
		return is, nil, nil // the sender is known without the index
	}
	return is, &counts, nil
}

// List gives a page of senders.
func (s *Service) List(ctx context.Context, state, owner, after string, limit int) ([]domain.Listed, error) {
	out, err := s.Senders.List(ctx, state, owner, after, limit)
	if err != nil {
		return nil, away(ctx, "database", err)
	}
	return out, nil
}

// StreamOf is a stream with the id of its sender.
type StreamOf struct {
	domain.Stream
	Sender string
}

// Streams gives a page of streams across senders. sender is the id of one, or empty.
func (s *Service) Streams(ctx context.Context, sender, state string, from, to int64, afterDevice, afterStream string, limit int) ([]StreamOf, error) {
	device := ""
	if sender != "" {
		is, found, err := s.Senders.One(ctx, sender)
		if err != nil {
			return nil, away(ctx, "database", err)
		}
		if !found {
			return nil, errs.New("sender_not_found")
		}
		device = is.DeviceID
	}
	rows, err := s.Index.Streams(ctx, device, state, from, to, afterDevice, afterStream, limit)
	if err != nil {
		return nil, away(ctx, "index", err)
	}
	var devices []string
	for _, r := range rows {
		devices = append(devices, r.Device)
	}
	ids, err := s.Senders.IDs(ctx, devices)
	if err != nil {
		return nil, away(ctx, "database", err)
	}
	out := make([]StreamOf, len(rows))
	for i, r := range rows {
		out[i] = StreamOf{r, ids[r.Device]}
	}
	return out, nil
}

// stream finds the sender and the stream of a route.
func (s *Service) stream(ctx context.Context, id, stream string) (domain.Listed, domain.StreamHead, error) {
	is, found, err := s.Senders.One(ctx, id)
	if err != nil {
		return is, domain.StreamHead{}, away(ctx, "database", err)
	}
	if !found {
		return is, domain.StreamHead{}, errs.New("sender_not_found")
	}
	if stream != record.StreamInstall && !record.IsRunID(stream) {
		return is, domain.StreamHead{}, errs.New("stream_not_found")
	}
	ended, err := s.Deletions.Of(ctx, is.DeviceID, stream)
	if err != nil {
		return is, domain.StreamHead{}, away(ctx, "database", err)
	}
	var through, closed int64
	cause := ""
	for _, d := range ended {
		if d.Last > through {
			through, cause = d.Last, d.Cause
		}
		// A stream goes on after an end by age, also when every record of it ended.
		if d.Cause != domain.CauseRetention {
			closed = max(closed, d.Last)
		}
	}
	head, found, err := s.Index.Stream(ctx, is.DeviceID, stream)
	if err != nil {
		return is, head, away(ctx, "index", err)
	}
	// An index that has not reached the records after the ended ones yet says deleted for a moment, never the reverse.
	if closed > 0 && (!found || closed >= head.Seq) {
		return is, head, errs.New("stream_deleted")
	}
	if !found {
		return is, head, errs.New("stream_not_found")
	}
	head.Ended, head.EndedCause = through, cause
	// The index may know of the tombstone before the table does.
	if head.State == domain.StreamDeleted {
		return is, head, errs.New("stream_deleted")
	}
	return is, head, nil
}

// Stream gives one stream of a sender.
func (s *Service) Stream(ctx context.Context, id, stream string) (domain.StreamHead, error) {
	_, head, err := s.stream(ctx, id, stream)
	return head, err
}

// Record is what the index holds of a record, and with content the stored bytes.
type Record struct {
	domain.Held
	Bytes []byte
}

// Records gives at most limit records of a stream from a sequence on, and the sequence of the next one, or 0 when none
// follows. With content each has its stored bytes, read from its segment and held against the index.
func (s *Service) Records(ctx context.Context, id, stream string, from int64, kind string, limit int, content bool) (out []Record, next int64, err error) {
	is, head, err := s.stream(ctx, id, stream)
	if err != nil {
		return nil, 0, err
	}
	// The index may still have what it took from the ended records.
	from = max(from, head.Ended+1)
	// One more than asked tells whether a record follows. No segment is opened for it.
	rows, err := s.Index.Records(ctx, is.DeviceID, stream, from, kind, limit+1)
	if err != nil {
		return nil, 0, away(ctx, "index", err)
	}
	if len(rows) > limit {
		next, rows = rows[limit].Seq, rows[:limit]
	}
	out = make([]Record, len(rows))
	for i, r := range rows {
		out[i].Held = r
	}
	if !content || len(rows) == 0 {
		return out, next, nil
	}
	stretches, err := s.Index.Stretches(ctx, is.DeviceID, stream, rows[0].Seq, rows[len(rows)-1].Seq)
	if err != nil {
		return nil, 0, away(ctx, "index", err)
	}
	of := segment.Stream{Owner: is.Owner, Device: is.DeviceID, ID: stream}
	at := 0
	for _, stretch := range stretches {
		for at < len(out) && out[at].Seq < stretch.First {
			at++ // no segment holds it: the index is ahead of what can be read
		}
		if at == len(out) || out[at].Seq > stretch.Last {
			continue // no record of the page lies in this segment
		}
		c, err := s.Segments.Read(ctx, of, stretch.Object, stretch.Key)
		if err != nil {
			return nil, 0, away(ctx, "objects", err)
		}
		for ; at < len(out) && out[at].Seq <= stretch.Last; at++ {
			place := out[at].Seq - c.First
			if place < 0 || place >= int64(len(c.Records)) {
				return nil, 0, away(ctx, "index", errors.New("the index names a record that its segment has not"))
			}
			line := c.Records[place]
			hash := record.HashOf(line)
			if [16]byte(hash[:16]) != out[at].Hash16 {
				return nil, 0, away(ctx, "index", errors.New("the index holds another record than the segment"))
			}
			out[at].Bytes = line
		}
	}
	for _, r := range out {
		if r.Bytes == nil {
			return nil, 0, away(ctx, "index", errors.New("no segment of the index holds a record"))
		}
	}
	return out, next, nil
}

// errEnough ends a walk over the blocks.
var errEnough = errors.New("enough")

// Head gives the newest block of the ledger. Nil: the ledger is empty.
func (s *Service) Head(ctx context.Context) (*ledger.Block, error) {
	from := int64(0)
	// The mark only spares reading: the blocks after it are read too.
	if m, found, err := s.Marks.Mark(ctx); err == nil && found && m.N > 1 {
		from = m.N - 1
	}
	var newest *ledger.Block
	if err := s.Chain.Blocks(ctx, from, func(b *ledger.Block) error { newest = b; return nil }); err != nil {
		return nil, s.ledgerAway(ctx, err)
	}
	return newest, nil
}

// Blocks gives the blocks from a number on, at most limit.
func (s *Service) Blocks(ctx context.Context, from int64, limit int) ([]*ledger.Block, error) {
	var out []*ledger.Block
	err := s.Chain.Blocks(ctx, from-1, func(b *ledger.Block) error {
		out = append(out, b)
		if len(out) == limit {
			return errEnough
		}
		return nil
	})
	if err != nil && !errors.Is(err, errEnough) {
		return nil, s.ledgerAway(ctx, err)
	}
	return out, nil
}

func (s *Service) ledgerAway(ctx context.Context, err error) error {
	if errors.Is(err, ledger.ErrBehind) {
		return errs.New("ledger_behind")
	}
	return away(ctx, "objects", err)
}

// stamp writes a time in microseconds as RFC 3339 with milliseconds.
func stamp(micros int64) string {
	return time.UnixMicro(micros).UTC().Format("2006-01-02T15:04:05.000Z")
}
