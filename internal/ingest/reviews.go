package ingest

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/note"
)

// ReviewAlert is raised while the newest review of everything ends longer ago than the setting vor.review.every_days allows.
const ReviewAlert = "vor.review.due"

// reviewsEvery is the time between two looks at the table of the reviews.
const reviewsEvery = time.Minute

// ReviewRows are the table of the reviews. *store.Reviews is one.
type ReviewRows interface {
	Applied(ctx context.Context) (n int64, hash string, err error)
	Apply(ctx context.Context, from, n int64, hash string, found []domain.Review) (bool, error)
	Newest(ctx context.Context) (to int64, err error)
	Empty(ctx context.Context) error
}

// ReviewKeeper keeps a row for each review that the ledger names, and tells when the next one is due. All its members are
// needed.
type ReviewKeeper struct {
	Rows   ReviewRows
	Chain  Chain
	Alerts ledger.Alerts
	Clock  clock.Clock
	// EveryDays is how many days may pass after the end of the newest review of everything. 0: nobody is told.
	EveryDays func() int64

	keeping sync.Mutex
	due     alarm
	once    sync.Once
	kick    chan struct{}
}

func (k *ReviewKeeper) wake() chan struct{} {
	k.once.Do(func() { k.kick, k.due.key = make(chan struct{}, 1), ReviewAlert })
	return k.kick
}

// reviewsIn gives the reviews of a block.
func reviewsIn(b *ledger.Block) (out []domain.Review) {
	for i, e := range b.Entries {
		if e.Kind != ledger.KindReview || !e.Known() {
			continue
		}
		text := func(name string) string { t, _ := e.Value.Get(name).Text(); return t }
		whole := func(name string) int64 { n, _ := e.Value.Get(name).Whole(); return n }
		out = append(out, domain.Review{Block: b.N, Place: i, Scope: text("scope"), Device: text("device_id"), Stream: text("stream"),
			From: whole("from"), To: whole("to")})
	}
	return out
}

// Seen is called with every block that this copy reads.
func (k *ReviewKeeper) Seen(b *ledger.Block) {
	if len(reviewsIn(b)) == 0 {
		return
	}
	select {
	case k.wake() <- struct{}{}:
	default:
	}
}

// Run keeps the table until ctx ends: after each block with a review, and each minute.
func (k *ReviewKeeper) Run(ctx context.Context) {
	for {
		if err := k.Keep(ctx); err != nil && ctx.Err() == nil {
			logx.Event(ctx, "reviews.not_kept")
		}
		select {
		case <-ctx.Done():
			return
		case <-k.wake():
		case <-time.After(reviewsEvery):
		}
	}
}

// Keep brings the table up to the ledger, and raises or clears the alert. It is safe to call at any time and from several
// copies.
func (k *ReviewKeeper) Keep(ctx context.Context) error {
	k.wake()
	k.keeping.Lock()
	defer k.keeping.Unlock()
	if err := k.apply(ctx); err != nil {
		return err
	}
	return k.tell(ctx)
}

// apply brings the table up to the newest block.
func (k *ReviewKeeper) apply(ctx context.Context) error {
	for range tries {
		from, hash, err := k.Rows.Applied(ctx)
		if err != nil {
			return unavailable(err)
		}
		if from > 0 {
			// A store that was put back has no such block, or another one under its number.
			b, err := k.Chain.Block(ctx, from)
			if err != nil && !errs.Is(err, "not_found") {
				return err
			}
			if err != nil || b.Hash.String() != hash {
				logx.Event(ctx, "reviews.table_differs")
				if err := k.Rows.Empty(ctx); err != nil {
					return unavailable(err)
				}
				from = 0
			}
		}
		last := from
		var found []domain.Review
		err = k.Chain.Blocks(ctx, from, func(b *ledger.Block) error {
			found, last, hash = append(found, reviewsIn(b)...), b.N, b.Hash.String()
			return nil
		})
		// What was read before a fault counts.
		if last == from {
			return err
		}
		ok, applyErr := k.Rows.Apply(ctx, from, last, hash, found)
		if applyErr != nil {
			return unavailable(applyErr)
		}
		if ok {
			return err
		}
	}
	return unavailable(errMoved)
}

// errFirst ends a walk over the blocks at its first one.
var errFirst = errors.New("the first block")

// tell raises the alert while a review is due. Before the first one the time counts from the beginning of the ledger.
func (k *ReviewKeeper) tell(ctx context.Context) error {
	o, days := RegistryOptions{Alerts: k.Alerts}, k.EveryDays()
	if days == 0 {
		return k.due.set(ctx, o, nil)
	}
	newest, err := k.Rows.Newest(ctx)
	if err != nil {
		return unavailable(err)
	}
	if newest == 0 {
		err := k.Chain.Blocks(ctx, 0, func(b *ledger.Block) error { newest = b.At; return errFirst })
		if err != nil && !errors.Is(err, errFirst) {
			return err
		}
	}
	if newest == 0 || k.Clock.Now().UnixMicro()-newest <= days*(24*time.Hour).Microseconds() {
		return k.due.set(ctx, o, nil)
	}
	return k.due.set(ctx, o, map[string]any{"since": time.UnixMicro(newest).UTC().Format(time.RFC3339), "every_days": days})
}

// ReviewAsked is what somebody says that they reviewed: a stream of a sender, a sender, or everything, and for which time.
type ReviewAsked struct {
	Sender string `json:"sender"`
	Stream string `json:"stream"`
	From   string `json:"from"`
	To     string `json:"to"`
	Result string `json:"result"`
	Text   string `json:"text"`
}

// Review writes that somebody reviewed what was logged, with their words beside the chain. Nothing acts on it.
func (s *Service) Review(ctx context.Context, by caller, asked ReviewAsked) (domain.Review, error) {
	from, err := time.Parse(time.RFC3339Nano, asked.From)
	if err != nil || from.UnixMicro() < 0 {
		return domain.Review{}, httpx.Invalid("from")
	}
	to, err := time.Parse(time.RFC3339Nano, asked.To)
	// Nobody has reviewed what is still to come.
	if err != nil || !to.After(from) || to.After(s.Clock.Now()) {
		return domain.Review{}, httpx.Invalid("to")
	}
	switch {
	case asked.Stream != "" && asked.Sender == "":
		return domain.Review{}, httpx.Invalid("sender")
	case asked.Result != domain.ReviewClean && asked.Result != domain.ReviewFindings:
		return domain.Review{}, httpx.Invalid("result")
	case note.Check(asked.Text) != nil:
		return domain.Review{}, httpx.Invalid("text")
	}
	out := domain.Review{Scope: domain.ReviewTenant, Stream: asked.Stream, From: from.UnixMicro(), To: to.UnixMicro(), Sender: asked.Sender}
	var where []record.Member
	if asked.Sender != "" {
		now, err := s.current(ctx)
		if err != nil {
			return domain.Review{}, err
		}
		is, ok := now.senders[asked.Sender]
		if !ok {
			return domain.Review{}, errs.New("sender_not_found")
		}
		out.Scope, out.Device = domain.ReviewSender, is.DeviceID
		where = append(where, text("device_id", is.DeviceID))
		if asked.Stream != "" {
			if h, err := s.history(ctx, is, asked.Stream); err != nil {
				return domain.Review{}, err
			} else if h.last() == 0 {
				return domain.Review{}, errs.New("stream_not_found")
			}
			out.Scope = domain.ReviewStream
			where = append(where, text("stream", asked.Stream))
		}
	}
	members := append([]record.Member{text("kind", ledger.KindReview), text("scope", out.Scope)}, where...)
	out.Block, err = s.worded(ctx, by, asked.Text, append(members, record.Field("from", record.WholeValue(out.From)),
		record.Field("to", record.WholeValue(out.To)), text("result", asked.Result)))
	if err != nil {
		return domain.Review{}, err
	}
	// The list shows it at once. When that fails, the next look at the table does it.
	if err := s.Reviews.Keep(ctx); err != nil {
		logx.Event(ctx, "reviews.table_late")
	}
	return out, nil
}

// worded writes an entry that nothing acts on, with the words of who made it beside the chain, and gives its block.
func (s *Service) worded(ctx context.Context, by caller, words string, members []record.Member) (int64, error) {
	var kept note.Note
	named := false
	receipt, err := s.appended(ctx, by, func(refs []string) ([]record.Value, error) {
		if kept.ID == "" {
			var err error
			if kept, err = s.Notes.Put(ctx, by.author(refs), words); err != nil {
				return nil, err
			}
		}
		named = true
		return []record.Value{record.ObjectValue(append(slices.Clip(members), text("said", kept.Said), text("note", kept.ID),
			record.Field("by", by.by(refs)))...)}, nil
	})
	// A note may go only when no entry can name it: none was sent, or the ledger refused it.
	if kept.ID != "" && err != nil && (!named || errors.Is(err, ledger.ErrDropped)) {
		if err := s.Notes.Drop(context.WithoutCancel(ctx), kept); err != nil {
			logx.Event(ctx, "acts.note_left")
		}
	}
	if err != nil {
		return 0, err
	}
	return receipt.Block, nil
}
