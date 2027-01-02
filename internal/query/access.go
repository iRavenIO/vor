package query

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

const (
	// traceWithin is how long a read waits for its entry in the ledger.
	traceWithin = 5 * time.Second
	// The ledger is asked for the entry again after traceFirst, and then after twice as long each time, up to traceMost.
	traceFirst = 20 * time.Millisecond
	traceMost  = 320 * time.Millisecond
)

func init() {
	errs.Register("trace_unavailable", 503, "The ledger could not note in time that this is read. Nothing was handed out.")
}

// Commands sends the command that somebody is about to read. A *queue.Conn is one.
type Commands interface {
	PublishAs(ctx context.Context, subject, id string, actor queue.Actor, data any) error
}

// trace has the ledger say that somebody reads, and comes back once the entry was read from its signed block. An error
// means that nothing may be handed out.
func (s *Service) trace(ctx context.Context, by credential.Caller, note domain.AccessNote) error {
	untraced := func(why logx.Word) error {
		logx.Event(ctx, "query.trace_unavailable", logx.ErrorKind(why))
		return errs.New("trace_unavailable")
	}
	if s.Commands == nil {
		return untraced("queue")
	}
	head, err := s.Head(ctx)
	if err != nil {
		return err
	}
	if head != nil {
		note.Head = head.N
	}
	note.V, note.ID, note.At = domain.NoteForm, ids.New("vac"), s.Clock.Now().UnixMilli()
	note.By = domain.ExportBy{Kind: by.Kind, User: by.User, Key: by.Key, As: domain.As(by.Role)}
	actor := queue.Actor{Kind: by.Kind, ID: by.User}
	if by.Kind == credential.Key {
		actor.ID = by.Key
	}
	within := s.TraceWithin
	if within == 0 {
		within = traceWithin
	}
	ctx, stop := context.WithTimeout(ctx, within)
	defer stop()
	if err := s.Commands.PublishAs(ctx, domain.NoteCommand, "vor-note-"+note.ID, actor, note); err != nil {
		return untraced("queue")
	}
	seen := note.Head
	for wait := traceFirst; ; wait = min(2*wait, traceMost) {
		err := s.Chain.Blocks(ctx, seen, func(b *ledger.Block) error {
			for _, e := range b.Entries {
				if id, _ := e.Value.Get("id").Text(); e.Kind == ledger.KindAccess && id == note.ID {
					return errEnough
				}
			}
			seen = b.N
			return nil
		})
		if errors.Is(err, errEnough) {
			return nil
		}
		if err != nil && ctx.Err() == nil {
			return s.ledgerAway(ctx, err)
		}
		select {
		case <-ctx.Done():
			return untraced("late")
		case <-time.After(wait):
		}
	}
}

// Accesses says where the entries of the reads lie. *store.Index is one.
type Accesses interface {
	Accesses(ctx context.Context, asked domain.AccessAsked) ([]domain.AccessAt, error)
}

func listAccesses(s *Service, w http.ResponseWriter, r *http.Request) error {
	q, err := asked(r, "sender", "stream", "by", "from", "to", "cursor", "limit")
	if err != nil {
		return err
	}
	page, err := httpx.ReadPage(r)
	if err != nil {
		return err
	}
	in := domain.AccessAsked{Stream: q["stream"], Ref: q["by"], Limit: page.Limit + 1}
	if sender, ok := q["sender"]; ok && !ids.Valid(sender, "snd") {
		return httpx.Invalid("sender")
	}
	if ref, ok := q["by"]; ok && !ids.Valid(ref, "vp") {
		return httpx.Invalid("by")
	}
	if in.From, err = moment(q, "from"); err != nil {
		return err
	}
	if in.To, err = moment(q, "to"); err != nil {
		return err
	}
	if in.To > 0 && in.To < in.From {
		return httpx.Invalid("to")
	}
	if page.Cursor != "" {
		if err := httpx.DecodeCursor(page.Cursor, &in.After); err != nil {
			return err
		}
	}
	if sender := q["sender"]; sender != "" {
		is, found, err := s.Senders.One(r.Context(), sender)
		if err != nil {
			return away(r.Context(), "database", err)
		}
		if !found {
			return errs.New("sender_not_found")
		}
		in.Device = is.DeviceID
	}
	rows, err := s.Accesses.Accesses(r.Context(), in)
	if err != nil {
		return away(r.Context(), "index", err)
	}
	out := map[string]any{}
	if len(rows) > page.Limit {
		rows = rows[:page.Limit]
		out["next_cursor"] = httpx.EncodeCursor(rows[len(rows)-1])
	}
	list, err := s.accesses(r.Context(), rows)
	if err != nil {
		return err
	}
	out["accesses"] = list
	return httpx.JSON(w, http.StatusOK, out)
}

// accesses shows what the signed blocks say at these places.
func (s *Service) accesses(ctx context.Context, rows []domain.AccessAt) ([]map[string]any, error) {
	list, devices := make([]map[string]any, len(rows)), []string{}
	var b *ledger.Block
	for i, row := range rows {
		if b == nil || b.N != row.Block {
			var err error
			if b, err = s.Chain.Block(ctx, row.Block); err != nil {
				return nil, s.ledgerAway(ctx, err)
			}
		}
		if row.Place < 0 || row.Place >= len(b.Entries) {
			return nil, away(ctx, "index", errRow)
		}
		e := b.Entries[row.Place]
		if id, _ := e.Value.Get("id").Text(); e.Kind != ledger.KindAccess || id != row.ID {
			return nil, away(ctx, "index", errRow)
		}
		one := map[string]any{"block": b.N, "at": stamp(b.At)}
		for _, name := range []string{"id", "what", "device_id", "stream", "as"} {
			if is, ok := e.Value.Get(name).Text(); ok {
				one[name] = is
			}
		}
		for _, name := range []string{"from", "to"} {
			if is, ok := e.Value.Get(name).Whole(); ok {
				one[name] = is
			}
		}
		by := e.Value.Get("by")
		one["by"], _ = by.Get("ref").Text()
		if user, ok := by.Get("for").Text(); ok {
			one["for"] = user
		}
		if device, ok := one["device_id"].(string); ok {
			devices = append(devices, device)
		}
		list[i] = one
	}
	names, err := s.Senders.IDs(ctx, devices)
	if err != nil {
		return nil, away(ctx, "database", err)
	}
	for _, one := range list {
		if device, ok := one["device_id"].(string); ok && names[device] != "" {
			one["sender"] = names[device]
		}
	}
	return list, nil
}
