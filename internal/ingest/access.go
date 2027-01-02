package ingest

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

const (
	// accessAge is how old a command to note a read may be. The reader has long given up, so an entry would tell of a read
	// that did not happen. It is much longer than the reader waits, because the two clocks may differ.
	accessAge = time.Minute
	// mostAccesses is how many entries of reads are written side by side. They come into few blocks.
	mostAccesses = 64
)

// Reads writes into the ledger that somebody is about to read. All its exported members are needed.
type Reads struct {
	People People
	Ledger Follower
	Blocks Blocks
	Clock  clock.Clock

	once  sync.Once
	slots chan struct{}
	// taken are the ids that are being written.
	taken sync.Map
}

// Begin writes the entry of a command beside others, and waits only while too many are being written. The command is not
// given back to the queue when it fails: without an entry nothing is handed out, and the reader asks again.
func (x *Reads) Begin(ctx context.Context, note domain.AccessNote) {
	x.once.Do(func() { x.slots = make(chan struct{}, mostAccesses) })
	select {
	case x.slots <- struct{}{}:
	case <-ctx.Done():
		return
	}
	go func() {
		defer func() { <-x.slots }()
		// The command was taken, so its own context may end.
		ctx, stop := context.WithTimeout(context.WithoutCancel(ctx), accessAge)
		defer stop()
		if err := x.Note(ctx, note); err != nil {
			logx.Event(ctx, "access.not_entered", logx.ErrorKind("ledger"))
		}
	}()
}

// Note writes the entry of a command. The same command twice gives one entry.
func (x *Reads) Note(ctx context.Context, note domain.AccessNote) error {
	drop := func(why logx.Word) error {
		logx.Event(ctx, "access.note_dropped", logx.ErrorKind(why))
		return nil
	}
	by := callerOf(credential.Caller{Kind: note.By.Kind, User: note.By.User, Key: note.By.Key})
	as, ok := readAs(note.By)
	switch {
	case note.V != domain.NoteForm || !ids.Valid(note.ID, "vac") || !ok || !whole(note, as):
		return drop("form")
	case by.owner.ID == "":
		return drop("nobody")
	case x.Clock.Now().Sub(time.UnixMilli(note.At)) > accessAge:
		return drop("late")
	}
	if _, twice := x.taken.LoadOrStore(note.ID, true); twice {
		return nil
	}
	defer x.taken.Delete(note.ID)
	if err := x.Ledger.Follow(ctx); err != nil {
		return err
	}
	err := x.Blocks.Blocks(ctx, max(note.Head, 0), func(b *ledger.Block) error {
		if slices.ContainsFunc(b.Entries, func(e ledger.Entry) bool {
			id, _ := e.Value.Get("id").Text()
			return e.Kind == ledger.KindAccess && id == note.ID
		}) {
			return errFound
		}
		return nil
	})
	if errors.Is(err, errFound) {
		return nil
	}
	if err != nil {
		return err
	}
	_, err = x.People.Append(ctx, by.people(), func(refs []string) ([]record.Value, error) {
		return []record.Value{accessEntry(note, by.by(refs), as)}, nil
	})
	return err
}

// whole says whether a command names all that its entry needs. A session is of an auditor, and is no read of a stream.
func whole(note domain.AccessNote, as string) bool {
	switch note.What {
	case domain.AccessContent, domain.AccessVerify:
		return note.Device != "" && note.Stream != ""
	case domain.AccessSession:
		return as == domain.AsAuditor && note.Device == "" && note.Stream == "" && note.From == 0 && note.To == 0
	}
	return false
}

// readAs gives in what role somebody read, and false for a word that is no such role.
func readAs(by domain.ExportBy) (string, bool) {
	switch by.As {
	case "", domain.AsMember:
		return domain.AsMember, true
	case domain.AsAuditor:
		return domain.AsAuditor, true
	}
	return "", false
}

// accessEntry is the entry of a read.
func accessEntry(note domain.AccessNote, by record.Value, as string) record.Value {
	members := []record.Member{text("kind", ledger.KindAccess), text("id", note.ID), text("what", note.What)}
	if note.Device != "" {
		members = append(members, text("device_id", note.Device), text("stream", note.Stream))
	}
	if note.From > 0 {
		members = append(members, record.Field("from", record.WholeValue(note.From)), record.Field("to", record.WholeValue(note.To)))
	}
	return record.ObjectValue(append(members, record.Field("by", by), text("as", as))...)
}
