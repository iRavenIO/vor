package query

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/segment"
	"github.com/iRavenIO/vor/internal/verify"
)

// Faults that only the place where a run is stored can show, beside those of package verify.
const (
	// faultSegment: a stored segment does not open. It was changed, moved, or is gone.
	faultSegment = "segment"
	// faultKey: the key of a stored segment was destroyed, so what it held cannot be read any more.
	faultKey = "key"
	// faultBlock: a block of the ledger does not open, or does not name the segment that the index found in it.
	faultBlock = "block"
)

// Stored is a run as Vör holds it: what the verifier needs, and the blocks whose entries name its segments.
type Stored struct {
	Sender domain.Listed
	Run    verify.Run
	// Keys are the keys of the sender, in the order of the ledger, also those that it had before.
	Keys []record.PublicKey
	// Lines are the records, from record 1 on.
	Lines [][]byte
	// Blocks are the blocks that name a segment of the stream, in order, each once.
	Blocks []*ledger.Block
	// Damaged is set when something stored does not open. Nothing more was read then.
	Damaged *verify.Verdict
}

func keysOf(is domain.Sender) ([]record.PublicKey, error) {
	keys := make([]record.PublicKey, 0, len(is.AllKeys()))
	for _, k := range is.AllKeys() {
		key, err := record.NewPublicKey(k.Alg, k.Public)
		if err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	return keys, nil
}

// segmentOf finds the entry of a block that names the segment of a stream that begins at first.
func segmentOf(b *ledger.Block, device, stream string, first int64) (verify.Stretch, string, string, bool) {
	for _, e := range b.Entries {
		text := func(name string) string { t, _ := e.Value.Get(name).Text(); return t }
		from, _ := e.Value.Get("first").Whole()
		if e.Kind != ledger.KindSegment || text("device_id") != device || text("stream") != stream || from != first {
			continue
		}
		last, _ := e.Value.Get("last").Whole()
		head, ok := record.ParseHash(text("head"))
		return verify.Stretch{First: first, Last: last, Head: head, Block: b.N}, text("object"), text("key"), ok
	}
	return verify.Stretch{}, "", "", false
}

// read reads the segments of a stream. The index says in which blocks their entries stand. What the entries say is
// read in the blocks themselves, so the index is trusted for nothing but the place.
func (s *Service) read(ctx context.Context, is domain.Listed, stream string, blocks map[int64]*ledger.Block) (stretches []verify.Stretch,
	lines, seals [][]byte, damaged *verify.Verdict, err error) {
	found, err := s.Index.Stretches(ctx, is.DeviceID, stream, 1, math.MaxInt64)
	if err != nil {
		return nil, nil, nil, nil, away(ctx, "index", err)
	}
	of := segment.Stream{Owner: is.Owner, Device: is.DeviceID, ID: stream}
	for _, f := range found {
		b := blocks[f.Block]
		if b == nil {
			if b, err = s.Chain.Block(ctx, f.Block); errors.Is(err, ledger.ErrBehind) {
				return nil, nil, nil, &verify.Verdict{State: verify.Fault, Kind: faultBlock, Block: f.Block, Count: 1}, nil
			} else if err != nil {
				return nil, nil, nil, nil, away(ctx, "objects", err)
			}
			blocks[f.Block] = b
		}
		stretch, object, key, ok := segmentOf(b, is.DeviceID, stream, f.First)
		if !ok {
			return nil, nil, nil, nil, away(ctx, "index", errors.New("the index names a block that has no such segment"))
		}
		c, err := s.Segments.Read(ctx, of, object, key)
		if errors.Is(err, segment.ErrKeyGone) {
			return nil, nil, nil, &verify.Verdict{State: verify.Fault, Kind: faultKey, Seq: stretch.First, Block: stretch.Block, Count: 1}, nil
		} else if errors.Is(err, segment.ErrDamaged) || errors.Is(err, segment.ErrMissing) || errors.Is(err, segment.ErrRefused) {
			return nil, nil, nil, &verify.Verdict{State: verify.Fault, Kind: faultSegment, Seq: stretch.First, Block: stretch.Block, Count: 1}, nil
		} else if err != nil {
			return nil, nil, nil, nil, away(ctx, "objects", err)
		}
		stretches, lines, seals = append(stretches, stretch), append(lines, c.Records...), append(seals, c.Seals...)
	}
	return stretches, lines, seals, nil, nil
}

// Stored reads a run as it is stored: the sender with its keys, the records and the seals from the segments, what the
// ledger says of them, and what the device sent of its installation log. most is the most records that are read.
func (s *Service) Stored(ctx context.Context, id, stream string, most int64) (Stored, error) {
	var out Stored
	if !record.IsRunID(stream) {
		return out, httpx.Invalid("stream")
	}
	is, head, err := s.stream(ctx, id, stream)
	if err != nil {
		return out, err
	}
	if head.Ended > 0 {
		// The code of the log checks a run from its first record on.
		return out, errs.New("stream_deleted", map[string]any{"through": head.Ended})
	}
	if head.Seq > most {
		return out, errs.New("verify_too_large", map[string]any{"records": head.Seq, "most": most})
	}
	keys, err := keysOf(is.Sender)
	if err != nil {
		return out, away(ctx, "database", err)
	}
	out.Sender, out.Keys = is, keys
	out.Run = verify.Run{RunID: stream, DeviceID: is.DeviceID, Keys: record.KeysOf(keys...), Policy: record.PolicyHybrid}
	blocks := map[int64]*ledger.Block{}
	var seals [][]byte
	if out.Run.Stretches, out.Lines, seals, out.Damaged, err = s.read(ctx, is, stream, blocks); err != nil || out.Damaged != nil {
		return out, err
	}
	// The installation log of the device, as far as it sent it: its entries say which runs there are and how they ended.
	// One that was deleted, or its first entries, is taken as one that was never sent.
	gone, err := s.Deletions.Of(ctx, is.DeviceID, record.StreamInstall)
	if err != nil {
		return out, away(ctx, "database", err)
	}
	if len(gone) > 0 {
		out.Run.Records, out.Run.Seals = slices.Values(out.Lines), seals
		out.Blocks = ordered(blocks)
		return out, nil
	}
	_, bodies, installSeals, damaged, err := s.read(ctx, is, record.StreamInstall, map[int64]*ledger.Block{})
	if err != nil || damaged != nil {
		out.Damaged = damaged
		return out, err
	}
	for i, body := range bodies {
		entry, ok := verify.InstallEntry(body, int64(i+1))
		if !ok {
			out.Damaged = &verify.Verdict{State: verify.Fault, Kind: string(record.FaultInstallLog), Count: 1}
			return out, nil
		}
		out.Run.Install = append(out.Run.Install, entry)
	}
	out.Run.Records, out.Run.Seals = slices.Values(out.Lines), append(seals, installSeals...)
	out.Blocks = ordered(blocks)
	return out, nil
}

// ordered gives blocks in the order of their numbers.
func ordered(blocks map[int64]*ledger.Block) []*ledger.Block {
	var out []*ledger.Block
	for _, n := range slices.Sorted(maps.Keys(blocks)) {
		out = append(out, blocks[n])
	}
	return out
}

// Verify checks a stored run in place: with the keys of its sender, and against the entries of the ledger.
func (s *Service) Verify(ctx context.Context, id, stream string) (verify.Verdict, error) {
	held, err := s.Stored(ctx, id, stream, verify.MaxRecords)
	if err != nil {
		return verify.Verdict{}, err
	}
	if held.Damaged != nil {
		return *held.Damaged, nil
	}
	return verify.Check(held.Run), nil
}
