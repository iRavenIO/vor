package ingest

import (
	"context"
	"errors"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

// Exports are the exports in the tables. *store.Exports is one.
type Exports interface {
	One(ctx context.Context, id string) (domain.Export, bool, error)
	Entered(ctx context.Context, id, by string, block int64) error
}

// Exporter writes into the ledger that an export was made. All its members are needed.
type Exporter struct {
	Exports Exports
	People  People
	Ledger  Follower
	Blocks  Blocks
	Events  Events
}

// errFound ends a walk over the blocks.
var errFound = errors.New("found")

// dropped says in the log that a command is not taken, and why. It will not be taken later either, so it is not given
// back to the queue.
func dropped(ctx context.Context, why logx.Word) error {
	logx.Event(ctx, "export.note_dropped", logx.ErrorKind(why))
	return nil
}

// entered looks for the entry of an export in the blocks after the one that was the newest when its files were made.
func (x *Exporter) entered(ctx context.Context, e domain.Export) (block int64, by string, err error) {
	err = x.Blocks.Blocks(ctx, max(e.Head-1, 0), func(b *ledger.Block) error {
		for _, entry := range b.Entries {
			if id, _ := entry.Value.Get("id").Text(); entry.Kind == ledger.KindExport && id == e.ID {
				who := entry.Value.Get("by")
				if by, _ = who.Get("for").Text(); by == "" {
					by, _ = who.Get("ref").Text()
				}
				block = b.N
				return errFound
			}
		}
		return nil
	})
	if errors.Is(err, errFound) {
		err = nil
	}
	return block, by, err
}

// Note takes the command that the files of an export were made, and writes the entry of it, with the one that says
// that somebody read. Until then the export is not ready, so nothing is handed out before. The same command twice
// gives one entry: the table says whether the entry was written, and where the table could not be told, the ledger
// itself is asked. An error means that the command must come again.
func (x *Exporter) Note(ctx context.Context, note domain.ExportNote) error {
	if note.V != domain.NoteForm || !ids.Valid(note.ID, "vxp") {
		return dropped(ctx, "form")
	}
	e, found, err := x.Exports.One(ctx, note.ID)
	if err != nil {
		return err
	}
	switch {
	case !found:
		return dropped(ctx, "unknown")
	case e.State == domain.ExportReady:
		return x.tell(ctx, e)
	case e.State == domain.ExportPending:
		// The command was faster than the row: it comes again.
		return errors.New("ingest: the export is not made yet")
	case e.State != domain.ExportMade || len(e.Files) == 0:
		return dropped(ctx, "over")
	case note.Device != e.Device || note.Stream != e.Stream || note.File != e.Files[0].Hash:
		// The table is what was made. A command that says something else is not from the one who made it.
		return dropped(ctx, "differs")
	}
	as, ok := readAs(note.By)
	if !ok {
		return dropped(ctx, "form")
	}
	by := callerOf(credential.Caller{Kind: note.By.Kind, User: note.By.User, Key: note.By.Key})
	if by.owner.ID == "" {
		return dropped(ctx, "nobody")
	}
	if err := x.Ledger.Follow(ctx); err != nil {
		return err
	}
	block, ref, err := x.entered(ctx, e)
	if err != nil {
		return err
	}
	if block == 0 {
		read := domain.AccessNote{ID: ids.New("vac"), What: domain.AccessExport, Device: e.Device, Stream: e.Stream}
		if e.Device == "" && e.Evidence == nil {
			read.What = domain.AccessCopy
		}
		receipt, err := x.People.Append(ctx, by.people(), func(refs []string) ([]record.Value, error) {
			ref = refs[0]
			members := []record.Member{text("kind", ledger.KindExport), text("id", e.ID)}
			if e.Device != "" {
				members = append(members, text("device_id", e.Device), text("stream", e.Stream))
			}
			known := e.Evidence != nil && e.Evidence.Identities
			if known {
				members = append(members, record.Field("identities", record.BoolValue(true)))
			}
			out := []record.Value{record.ObjectValue(append(members, text("file_sha384", e.Files[0].Hash), record.Field("by", by.by(refs)))...),
				accessEntry(read, by.by(refs), as)}
			if known {
				out = append(out, accessEntry(domain.AccessNote{ID: ids.New("vac"), What: domain.AccessIdentity}, by.by(refs), as))
			}
			return out, nil
		})
		if err != nil {
			return err
		}
		block = receipt.Block
	}
	if err := x.Exports.Entered(ctx, e.ID, ref, block); err != nil {
		return err
	}
	e.Block = block
	return x.tell(ctx, e)
}

// tell sends the event that an export was made. The queue takes the same event once.
func (x *Exporter) tell(ctx context.Context, e domain.Export) error {
	data := map[string]any{"id": e.ID, "block": e.Block}
	if e.Device != "" {
		data["device_id"], data["stream"] = e.Device, e.Stream
	}
	return x.Events.PublishAs(ctx, "odin.vor.export.made", "vor-export-"+e.ID, queue.Actor{}, data)
}
