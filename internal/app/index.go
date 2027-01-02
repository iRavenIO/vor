package app

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/iRavenIO/odin/pkg/ch"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/settings"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/index"
	ingestion "github.com/iRavenIO/vor/internal/ingest"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/segment"
	"github.com/iRavenIO/vor/internal/store"
)

const (
	traceStore = "odin.resource.trace_store."
	// announceFor is how old a block may be to be announced to the indexer. An older one is found by the sweep.
	announceFor = time.Minute
)

// trace is the connection to the trace store that the settings name now.
type trace struct {
	p *program

	mu   sync.Mutex
	conn *ch.Conn
	cfg  ch.Config
}

// open gives the connection. It is domain.ErrNoIndex while no trace store is set.
func (t *trace) open(ctx context.Context) (store.Trace, error) {
	if !t.p.settings.Ready() || t.p.settings.Text(traceStore+"endpoint") == "" {
		return nil, domain.ErrNoIndex
	}
	password, err := t.p.settings.Secret(ctx, traceStore+"password")
	if err != nil && !errors.Is(err, settings.ErrNotSet) {
		return nil, err
	}
	defer clear(password)
	cfg := ch.Config{Address: t.p.settings.Text(traceStore + "endpoint"), User: t.p.settings.Text(traceStore + "user"),
		Password: string(password), TLS: t.p.settings.Bool(traceStore + "secure")}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.conn == nil || t.cfg.Address != cfg.Address || t.cfg.User != cfg.User || t.cfg.Password != cfg.Password || t.cfg.TLS != cfg.TLS {
		conn, err := ch.Open(cfg)
		if err != nil {
			return nil, err
		}
		if t.conn != nil {
			_ = t.conn.Close()
		}
		t.conn, t.cfg = conn, cfg
	}
	return t.conn, nil
}

func (t *trace) close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.conn != nil {
		_ = t.conn.Close()
		t.conn = nil
	}
}

// indexRows is the index of this ledger in the trace store.
func (p *program) indexRows(t *trace) *store.Index {
	return &store.Index{Conn: t.open, In: p.name, Tenant: p.tenant}
}

// owners tells the owner of a sender from the tables of the senders.
type owners struct {
	rows *store.Senders

	mu    sync.Mutex
	known map[string]string
}

var errNoOwner = errors.New("the sender of a segment is not in the tables yet")

// Owner gives the reference of the owner of a sender. The tables follow the ledger, so a sender that is not there yet is
// there a moment later: the block is then indexed at the next sweep.
func (o *owners) Owner(ctx context.Context, device string) (string, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if is, ok := o.known[device]; ok {
		return is, nil
	}
	all, _, err := o.rows.All(ctx)
	if err != nil {
		return "", err
	}
	o.known = map[string]string{}
	for _, s := range all {
		o.known[s.DeviceID] = s.Owner
	}
	is, ok := o.known[device]
	if !ok {
		return "", errNoOwner
	}
	return is, nil
}

// newIndexer makes the indexer of this program over the sealed area.
func (p *program) newIndexer(o *areas, rows index.Rows) *index.Indexer {
	return index.New(index.Options{Chain: p.blocks(o.of(sealed)),
		Segments: segment.New(segment.Options{Sealed: o.of(sealed), Working: o.of(working), Sealer: p.sealer, Clock: clock.System{}, Tenant: p.tenant}),
		Rows:     rows, Owners: &owners{rows: p.senderRows()}, Alerts: p.alerts(), Clock: clock.System{}})
}

// announcing tells the indexer of each block that this copy sees while it is new. It never holds the ledger up: a block
// that is not announced is found by the sweep.
func announcing(seen func(ctx context.Context, b *ledger.Block) error, written chan<- int64) func(ctx context.Context, b *ledger.Block) error {
	return func(ctx context.Context, b *ledger.Block) error {
		if err := seen(ctx, b); err != nil {
			return err
		}
		if time.Since(time.UnixMicro(b.At)) < announceFor {
			select {
			case written <- b.N:
			default:
			}
		}
		return nil
	}
}

// announce sends the command to index for each block that was written, until ctx ends. Every copy sees every block, so
// the command has an id of its block, and the queue keeps one of them.
func (p *program) announce(ctx context.Context, written <-chan int64) {
	for {
		select {
		case <-ctx.Done():
			return
		case n := <-written:
			id := "vor-index-" + strconv.FormatInt(n, 10)
			if err := p.queue.PublishAs(ctx, index.Command, id, queue.Actor{}, map[string]int64{"v": index.CommandForm, "n": n}); err != nil && ctx.Err() == nil {
				logx.Event(ctx, "index.not_announced", logx.ErrorKind("queue"))
			}
		}
	}
}

// consume hands on the messages of one subject until ctx ends. It begins again when the queue was away. The name of a
// consumer is that of the product, the service and the purpose, and the copies of a service share it.
func (p *program) consume(ctx context.Context, stream, purpose, subject string, failed logx.Word, h func(ctx context.Context, m queue.Message) error) {
	for ctx.Err() == nil {
		if err := p.queue.Consume(ctx, stream, product+"-"+ingest+"-"+purpose, []string{subject}, h); err != nil && ctx.Err() == nil {
			logx.Event(ctx, failed, logx.ErrorKind("queue"))
		}
		select {
		case <-ctx.Done():
		case <-time.After(checkEvery):
		}
	}
}

// consumeIndex gives each command to index to the indexer as a kick. The same command twice has the effect of once: the
// indexer reads what is above the highest indexed block, whatever the command names.
func (p *program) consumeIndex(ctx context.Context, kick chan<- struct{}) {
	p.consume(ctx, "VOR", "index", index.Command, "index.commands_not_read", func(context.Context, queue.Message) error {
		select {
		case kick <- struct{}{}:
		default:
		}
		return nil
	})
}

// consumeNotes gives each command that an export was made to enter, which writes the entry of it, each that somebody is
// about to read to read, and each that the store was checked to checked. A command that cannot be read is not taken again.
func (p *program) consumeNotes(ctx context.Context, enter func(ctx context.Context, note domain.ExportNote) error,
	read func(ctx context.Context, note domain.AccessNote), checked func(ctx context.Context, note domain.CheckNote) error) {
	p.consume(ctx, "VOR", "note", domain.NoteCommand, "export.notes_not_read", func(ctx context.Context, m queue.Message) error {
		var store domain.CheckNote
		if err := json.Unmarshal(m.Data, &store); err == nil && store.What == domain.NoteChecked {
			return checked(ctx, store)
		}
		// A command that names what is read is that of a read.
		var access domain.AccessNote
		if err := json.Unmarshal(m.Data, &access); err == nil && access.What != "" {
			read(ctx, access)
			return nil
		}
		var note domain.ExportNote
		if err := json.Unmarshal(m.Data, &note); err != nil {
			logx.Event(ctx, "export.note_dropped", logx.ErrorKind("form"))
			return nil
		}
		return enter(ctx, note)
	})
}

// consumeUsers hands on each user of this installation that Heimdall deleted.
func (p *program) consumeUsers(ctx context.Context, gone func(ctx context.Context, m queue.Message) error) {
	p.consume(ctx, "EVENTS", "users", ingestion.UserDeleted, "senders.users_not_followed", func(ctx context.Context, m queue.Message) error {
		if m.Tenant != p.tenant {
			return nil
		}
		return gone(ctx, m)
	})
}

// reindex empties the index and builds it again from the first block. It is run by hand.
func (p *program) reindex(ctx context.Context) error {
	background, stop := context.WithCancel(ctx)
	defer stop()
	if err := p.settings.Start(background, p.cache, p.queue); err != nil {
		return err
	}
	for !p.settings.Ready() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(checkEvery):
		}
	}
	t := &trace{p: p}
	defer t.close()
	o := p.areas()
	if err := o.checked(ctx, func() <-chan time.Time { return time.After(checkEvery) }); err != nil {
		return err
	}
	rows := p.indexRows(t)
	if err := p.newIndexer(o, rows).Reindex(ctx); err != nil {
		return err
	}
	reached, err := rows.Reached(ctx)
	if err != nil {
		return err
	}
	logx.Event(ctx, "index.built", logx.Count(int(reached)))
	return nil
}
