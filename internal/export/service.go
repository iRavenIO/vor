package export

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha512"
	"encoding/hex"
	"errors"
	"io"
	"maps"
	"slices"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/query"
	"github.com/iRavenIO/vor/internal/verify"
)

func init() {
	errs.Register("export_not_found", 404, "There is no such export.")
	errs.Register("export_not_ready", 409, "The files of the export are not ready yet.")
	errs.Register("export_too_large", 413, "The run has more records than one export takes.")
}

const (
	// folder is where the files lie in the working area: export/<id>/<name>.
	folder = "export/"
	// AddressLife is how long a signed address of a file is good.
	AddressLife = 10 * time.Minute
	// giveUp is how long an export may take. After it the export has failed.
	giveUp = 30 * time.Minute
	// sweepMost is the most exports that one pass ends or removes.
	sweepMost = 100
	// sendTries is how often the command is sent before the export fails.
	sendTries = 3
)

// Runs reads what is stored. *query.Service is one.
type Runs interface {
	Stream(ctx context.Context, id, stream string) (domain.StreamHead, error)
	Stored(ctx context.Context, id, stream string, most int64) (query.Stored, error)
	Head(ctx context.Context) (*ledger.Block, error)
}

// Index tells where the ledger speaks of a sender.
type Index interface {
	Reached(ctx context.Context) (int64, error)
	About(ctx context.Context, device, stream string) ([]int64, error)
	// Stamps gives the newest block before first that holds a time stamp, and the next ones after last, in order.
	Stamps(ctx context.Context, first, last int64, most int) ([]int64, error)
}

// Chain reads the blocks.
type Chain interface {
	Block(ctx context.Context, n int64) (*ledger.Block, error)
	Blocks(ctx context.Context, n int64, each func(b *ledger.Block) error) error
}

// Files is the working area of the object store, where the files of the exports lie.
type Files interface {
	PutIfAbsent(ctx context.Context, key string, r io.Reader, size int64) (bool, error)
	List(ctx context.Context, prefix, after string) ([]blob.Object, error)
	Delete(ctx context.Context, key string) error
	Presign(ctx context.Context, method, key string, life time.Duration) (string, error)
}

// Sealed is the area of the object store that holds the blocks.
type Sealed interface {
	List(ctx context.Context, prefix, after string) ([]blob.Object, error)
	Get(ctx context.Context, key string) (io.ReadCloser, error)
}

// Rows are the exports in the tables. *store.Exports is one.
type Rows interface {
	Add(ctx context.Context, e domain.Export) error
	One(ctx context.Context, id string) (domain.Export, bool, error)
	Made(ctx context.Context, id string, files []domain.ExportFile, head int64) error
	Failed(ctx context.Context, id string) error
	Removed(ctx context.Context, id string) error
	Before(ctx context.Context, asked int64, limit int, state, or string) ([]domain.Export, error)
}

// Openings says who a reference is.
type Openings interface {
	Openings(ctx context.Context, ref string) ([]record.Value, error)
}

// Commands sends the command that an export was made. A *queue.Conn is one.
type Commands interface {
	PublishAs(ctx context.Context, subject, id string, actor queue.Actor, data any) error
}

// Service makes exports, gives their files out and removes them. All its members but Start are needed.
type Service struct {
	Runs     Runs
	Index    Index
	Chain    Chain
	Files    Files
	Sealed   Sealed
	Rows     Rows
	Commands Commands
	Clock    clock.Clock
	// Tenant and Origin are what the first line of an evidence file says.
	Tenant, Origin string
	// KeepHours gives the hours after which the files of an export are removed.
	KeepHours func() int64
	// SilentDays gives the days after which a sender counts as silent, for an evidence package.
	SilentDays func() int64
	// Openings opens the references of an evidence package. *persons.Persons is one.
	Openings Openings
	// Start runs the making of an export beside the request. Without it each runs on its own. Tests set it.
	Start func(work func())
}

// away is the answer while a store does not answer. No error text goes into the log.
func away(ctx context.Context, store string, err error) error {
	if errors.Is(err, context.Canceled) {
		return err
	}
	logx.Event(ctx, "export.store_away", logx.ErrorKind(logx.Word(store)))
	return errs.New("store_unavailable", map[string]any{"store": store})
}

// Ask begins an export of a run, or with whole of the ledger, and answers before its files are made. The caller is kept
// only until the command is sent: the tables never hold who it was.
func (s *Service) Ask(ctx context.Context, by credential.Caller, sender, stream string, whole bool) (domain.Export, error) {
	e := domain.Export{ID: ids.New("vxp"), State: domain.ExportPending, Sender: sender, Stream: stream}
	if !whole {
		if !ids.Valid(sender, "snd") {
			return e, errs.New("sender_not_found")
		}
		if !record.IsRunID(stream) {
			return e, httpx.Invalid("stream")
		}
		head, err := s.Runs.Stream(ctx, sender, stream)
		if err != nil {
			return e, err
		}
		if head.Seq > verify.MaxRecords {
			return e, errs.New("export_too_large", map[string]any{"records": head.Seq, "most": verify.MaxRecords})
		}
		e.Device = head.Device
	}
	if err := s.Rows.Add(ctx, e); err != nil {
		return e, away(ctx, "database", err)
	}
	e.Asked = s.Clock.Now().UnixMilli()
	s.begin(ctx, by, e)
	return e, nil
}

// begin makes the files of an export beside the request.
func (s *Service) begin(ctx context.Context, by credential.Caller, e domain.Export) {
	note := domain.ExportNote{V: domain.NoteForm, ID: e.ID, Device: e.Device, Stream: e.Stream, By: domain.ExportBy{Kind: by.Kind, User: by.User, Key: by.Key, As: domain.As(by.Role)}}
	actor := queue.Actor{Kind: by.Kind, ID: by.User}
	if by.Kind == credential.Key {
		actor.ID = by.Key
	}
	work := func() {
		ctx, stop := context.WithTimeout(context.WithoutCancel(ctx), giveUp)
		defer stop()
		s.finish(ctx, e, note, actor)
	}
	if s.Start != nil {
		s.Start(work)
	} else {
		go work()
	}
}

// finish makes the files of an export and sends the command. Whatever fails, the export has failed and its files are
// removed: nothing is given out that the ledger does not know of.
func (s *Service) finish(ctx context.Context, e domain.Export, note domain.ExportNote, actor queue.Actor) {
	var files []domain.ExportFile
	var head int64
	var err error
	switch {
	case e.Evidence != nil:
		files, head, err = s.evidence(ctx, e)
	case e.Device == "":
		files, head, err = s.ledger(ctx, e)
	default:
		files, head, err = s.run(ctx, e)
	}
	kind := logx.Word("files")
	if err == nil {
		kind, err = "database", s.Rows.Made(ctx, e.ID, files, head)
	}
	if err == nil {
		note.File = files[0].Hash
		kind = "queue"
		for try := 0; try < sendTries; try++ {
			if err = s.Commands.PublishAs(ctx, domain.NoteCommand, "vor-note-"+e.ID, actor, note); err == nil {
				return
			}
		}
	}
	logx.Event(ctx, "export.failed", logx.ErrorKind(kind))
	s.remove(ctx, e.ID)
	_ = s.Rows.Failed(ctx, e.ID)
}

func hashOf(sum []byte) string { return "sha384:" + hex.EncodeToString(sum) }

// put writes one file of an export.
func (s *Service) put(ctx context.Context, id, name string, body []byte) (domain.ExportFile, error) {
	sum := sha512.Sum384(body)
	file := domain.ExportFile{Name: name, Key: folder + id + "/" + name, Hash: hashOf(sum[:]), Bytes: int64(len(body))}
	_, err := s.Files.PutIfAbsent(ctx, file.Key, bytes.NewReader(body), file.Bytes)
	return file, err
}

// errDamaged says that something stored does not open, so there is nothing whole to give out.
var errDamaged = errors.New("export: a stored segment or block does not open")

// run makes the two files of a run: the run in the format of the log, and what the ledger says of it.
func (s *Service) run(ctx context.Context, e domain.Export) ([]domain.ExportFile, int64, error) {
	file, said, head, err := s.both(ctx, e.Sender, e.Device, e.Stream)
	if err != nil {
		return nil, 0, err
	}
	first, err := s.put(ctx, e.ID, e.Stream+".jsonl", file)
	if err != nil {
		return nil, 0, err
	}
	second, err := s.put(ctx, e.ID, e.Stream+".vor.jsonl", said)
	if err != nil {
		return nil, 0, err
	}
	return []domain.ExportFile{first, second}, head, nil
}

// both gives the bytes of the two files of a run, and the newest block.
func (s *Service) both(ctx context.Context, sender, device, stream string) (file, said []byte, head int64, err error) {
	held, err := s.Runs.Stored(ctx, sender, stream, verify.MaxRecords)
	if err != nil {
		return nil, nil, 0, err
	}
	if held.Damaged != nil {
		return nil, nil, 0, errDamaged
	}
	var out bytes.Buffer
	if _, err := RunFile(&out, held.Run, held.Keys, held.Lines, s.Clock.Now()); err != nil {
		return nil, nil, 0, err
	}
	said, head, err = s.said(ctx, device, stream, held.Blocks)
	return out.Bytes(), said, head, err
}

// said gives the evidence file of a stream, and the newest block. read are blocks that were read already.
func (s *Service) said(ctx context.Context, device, stream string, read []*ledger.Block) ([]byte, int64, error) {
	now := s.Clock.Now()
	blocks, head, err := s.about(ctx, device, stream, read)
	if err != nil {
		return nil, 0, err
	}
	blocks, around, err := s.around(ctx, device, stream, blocks)
	if err != nil {
		return nil, 0, err
	}
	var out bytes.Buffer
	if err := Evidence(&out, About{Origin: s.Origin, Tenant: s.Tenant, Device: device, Stream: stream, Made: now, Around: around}, blocks, head); err != nil {
		return nil, 0, err
	}
	return out.Bytes(), head.N, nil
}

// about gives the blocks that an evidence file may need, in order, and the newest block. The index says which blocks
// speak of the sender as far as it has reached, and the blocks after that are read one by one: a block that the index
// has not seen yet is not left out. read are blocks that were read already.
func (s *Service) about(ctx context.Context, device, stream string, read []*ledger.Block) ([]*ledger.Block, *ledger.Block, error) {
	reached, err := s.Index.Reached(ctx)
	if err != nil {
		return nil, nil, err
	}
	numbers, err := s.Index.About(ctx, device, stream)
	if err != nil {
		return nil, nil, err
	}
	known := map[int64]*ledger.Block{}
	for _, b := range read {
		known[b.N] = b
	}
	var out []*ledger.Block
	var head *ledger.Block
	for _, n := range numbers {
		if n > reached {
			break
		}
		b := known[n]
		if b == nil {
			if b, err = s.Chain.Block(ctx, n); err != nil {
				return nil, nil, err
			}
		}
		out, head = append(out, b), b
	}
	err = s.Chain.Blocks(ctx, reached, func(b *ledger.Block) error {
		out, head = append(out, b), b
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	if head == nil || head.N < reached {
		if head, err = s.Chain.Block(ctx, reached); err != nil {
			return nil, nil, err
		}
	}
	return out, head, nil
}

const (
	// mostAround is how many blocks an evidence file shows to join time stamps to the receipts. The line of a header has about
	// 9 KB, so they are at most about 20 MB. An hour between two stamps has fewer blocks unless one comes each two seconds.
	mostAround = 2000
	// mostStamps is how many stamps after the last receipt are looked at. The first can be over a block before that
	// receipt, when it was asked for while the receipt was written, and each copy of ingest can write one.
	mostStamps = 8
)

var errFar = errors.New("export: the walk is at its end")

// around adds the blocks that join the time stamps around a run to its receipts, and gives their numbers: from the one with
// the newest stamp before the first receipt to the one with the first stamp over the last receipt or a later block. When
// they are too many, only the blocks with the stamps are added. blocks are those about the run, in order, with every block
// that the index has not seen.
func (s *Service) around(ctx context.Context, device, stream string, blocks []*ledger.Block) ([]*ledger.Block, map[int64]bool, error) {
	known, stamped := map[int64]*ledger.Block{}, map[int64]bool{}
	first, last := int64(0), int64(0)
	for _, b := range blocks {
		known[b.N] = b
		for _, e := range b.Entries {
			text := func(name string) string { t, _ := e.Value.Get(name).Text(); return t }
			switch {
			case e.Kind == ledger.KindTimestamp:
				stamped[b.N] = true
			case e.Kind == ledger.KindSegment && text("device_id") == device && text("stream") == stream:
				if first == 0 {
					first = b.N
				}
				last = b.N
			}
		}
	}
	if first == 0 {
		return blocks, nil, nil
	}
	numbers, err := s.Index.Stamps(ctx, first, last, mostStamps)
	if err != nil {
		return nil, nil, err
	}
	for _, n := range numbers {
		stamped[n] = true
	}
	from, to := int64(0), int64(0)
	for _, n := range slices.Sorted(maps.Keys(stamped)) {
		if n < first {
			from = n
		}
		if n <= last || to != 0 {
			continue
		}
		b := known[n]
		if b == nil {
			if b, err = s.Chain.Block(ctx, n); err != nil {
				return nil, nil, err
			}
			known[n] = b
		}
		for _, e := range b.Entries {
			if over, _ := e.Value.Get("n").Whole(); e.Kind == ledger.KindTimestamp && over >= last {
				to = n
			}
		}
	}
	if from == 0 && to == 0 {
		return blocks, nil, nil
	}
	around := map[int64]bool{}
	begin, end := cmp.Or(from, first), cmp.Or(to, last)
	if end-begin < mostAround {
		err := s.Chain.Blocks(ctx, begin-1, func(b *ledger.Block) error {
			if b.N > end {
				return errFar
			}
			known[b.N], around[b.N] = b, true
			return nil
		})
		if err != nil && !errors.Is(err, errFar) {
			return nil, nil, err
		}
	} else {
		for _, n := range []int64{from, to} {
			if n == 0 {
				continue
			}
			if around[n] = true; known[n] == nil {
				if known[n], err = s.Chain.Block(ctx, n); err != nil {
					return nil, nil, err
				}
			}
		}
	}
	// Evidence leaves out a block that was only looked at.
	all := make([]*ledger.Block, 0, len(known))
	for _, n := range slices.Sorted(maps.Keys(known)) {
		all = append(all, known[n])
	}
	return all, around, nil
}

// ledger makes the copy of the whole ledger: every block up to the newest, in one tar file.
func (s *Service) ledger(ctx context.Context, e domain.Export) ([]domain.ExportFile, int64, error) {
	head, err := s.Runs.Head(ctx)
	if err != nil {
		return nil, 0, err
	}
	if head == nil {
		return nil, 0, errors.New("export: the ledger has no block")
	}
	// A block that was written since is left for the next copy, so that the copy ends where its entry says.
	last := ledger.Key(head.N)
	objects, err := s.blocks(ctx, last, func(string) bool { return true })
	if err != nil {
		return nil, 0, err
	}
	file, err := s.tar(ctx, e.ID, "ledger.tar", objects, s.Sealed.Get)
	if err != nil {
		return nil, 0, err
	}
	return []domain.ExportFile{file}, head.N, nil
}

// blocks lists the objects of the ledger up to the one named last, as far as wanted says yes to their names.
func (s *Service) blocks(ctx context.Context, last string, wanted func(key string) bool) ([]blob.Object, error) {
	var objects []blob.Object
	for after := ""; ; {
		page, err := s.Sealed.List(ctx, ledger.Folder, after)
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			return objects, nil
		}
		for _, o := range page {
			if o.Key <= last && wanted(o.Key) {
				objects = append(objects, o)
			}
		}
		if after = page[len(page)-1].Key; after >= last {
			return objects, nil
		}
	}
}

// tar writes objects into one tar file of an export, while it reads them.
func (s *Service) tar(ctx context.Context, id, name string, objects []blob.Object, get func(ctx context.Context, key string) (io.ReadCloser, error)) (domain.ExportFile, error) {
	file := domain.ExportFile{Name: name, Key: folder + id + "/" + name, Bytes: TarSize(objects)}
	sum := sha512.New384()
	from, to := io.Pipe()
	go func() { _ = to.CloseWithError(Tar(ctx, io.MultiWriter(to, sum), objects, get)) }()
	_, err := s.Files.PutIfAbsent(ctx, file.Key, from, file.Bytes)
	_ = from.CloseWithError(err)
	if err != nil {
		return file, err
	}
	file.Hash = hashOf(sum.Sum(nil))
	return file, nil
}

// remove removes the files of an export, and tells whether none is left.
func (s *Service) remove(ctx context.Context, id string) bool {
	for {
		page, err := s.Files.List(ctx, folder+id+"/", "")
		if err != nil {
			return false
		}
		if len(page) == 0 {
			return true
		}
		for _, o := range page {
			if err := s.Files.Delete(ctx, o.Key); err != nil {
				return false
			}
		}
	}
}

// One gives an export, and once the ledger has its entry the addresses of its files. Each call signs new addresses.
func (s *Service) One(ctx context.Context, id string) (domain.Export, []query.ExportFile, error) {
	if !ids.Valid(id, "vxp") {
		return domain.Export{}, nil, errs.New("export_not_found")
	}
	e, found, err := s.Rows.One(ctx, id)
	if err != nil {
		return e, nil, away(ctx, "database", err)
	}
	if !found {
		return e, nil, errs.New("export_not_found")
	}
	if e.State == domain.ExportPending || e.State == domain.ExportMade {
		return e, nil, errs.New("export_not_ready", map[string]any{"state": e.State})
	}
	if e.State != domain.ExportReady {
		return e, nil, nil
	}
	out := make([]query.ExportFile, len(e.Files))
	for i, file := range e.Files {
		out[i].ExportFile = file
		if out[i].URL, err = s.Files.Presign(ctx, "GET", file.Key, AddressLife); err != nil {
			return e, nil, away(ctx, "objects", err)
		}
	}
	return e, out, nil
}

// RemoveAt gives the time in milliseconds after which the files of an export are removed.
func (s *Service) RemoveAt(e domain.Export) int64 {
	return e.Asked + s.KeepHours()*time.Hour.Milliseconds()
}

// Sweep removes the files of the exports whose time is over, and ends the exports that did not come to their end: the
// program stopped while it made one, or the command never reached the ledger.
func (s *Service) Sweep(ctx context.Context) {
	now := s.Clock.Now().UnixMilli()
	stuck, err := s.Rows.Before(ctx, now-giveUp.Milliseconds(), sweepMost, domain.ExportPending, domain.ExportMade)
	if err != nil {
		logx.Event(ctx, "export.sweep_failed", logx.ErrorKind("database"))
		return
	}
	for _, e := range stuck {
		if s.remove(ctx, e.ID) {
			_ = s.Rows.Failed(ctx, e.ID)
		}
	}
	old, err := s.Rows.Before(ctx, now-s.KeepHours()*time.Hour.Milliseconds(), sweepMost, domain.ExportReady, domain.ExportFailed)
	if err != nil {
		logx.Event(ctx, "export.sweep_failed", logx.ErrorKind("database"))
		return
	}
	for _, e := range old {
		if s.remove(ctx, e.ID) {
			_ = s.Rows.Removed(ctx, e.ID)
		}
	}
}
