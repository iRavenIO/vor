package export

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha512"
	"errors"
	"hash"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/evidence"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/verify"
)

// MostSamples is how many streams one evidence package takes.
const MostSamples = 20

// AskEvidence begins an evidence package and answers before its files are made.
func (s *Service) AskEvidence(ctx context.Context, by credential.Caller, asked domain.EvidenceAsked) (domain.Export, error) {
	e := domain.Export{ID: ids.New("vxp"), State: domain.ExportPending, Evidence: &asked}
	if len(asked.Samples) > MostSamples {
		return e, httpx.Invalid("samples")
	}
	// Every sample is in memory while the package is made, so together they are at most as long as one export.
	records := int64(0)
	for i, is := range asked.Samples {
		if slices.Contains(asked.Samples[:i], is) || !record.IsRunID(is.Stream) {
			return e, httpx.Invalid("samples")
		}
		head, err := s.Runs.Stream(ctx, is.Sender, is.Stream)
		if errs.Is(err, "stream_deleted") {
			continue
		}
		if err != nil {
			return e, err
		}
		if records += head.Seq; records > verify.MaxRecords {
			return e, errs.New("export_too_large", map[string]any{"records": records, "most": verify.MaxRecords})
		}
	}
	if err := s.Rows.Add(ctx, e); err != nil {
		return e, away(ctx, "database", err)
	}
	e.Asked = s.Clock.Now().UnixMilli()
	s.begin(ctx, by, e)
	return e, nil
}

// evidence makes the archive of an evidence package and its manifest. The manifest comes first: the ledger names it.
func (s *Service) evidence(ctx context.Context, e domain.Export) ([]domain.ExportFile, int64, error) {
	now := s.Clock.Now()
	p := evidence.Period{From: e.Evidence.From, To: e.Evidence.To, Silent: time.Duration(s.SilentDays()) * 24 * time.Hour}
	book, err := evidence.Read(ctx, s.Chain, p)
	if err != nil {
		return nil, 0, err
	}
	files := maps.Clone(book.Lists)
	files[evidence.Readme] = evidence.WriteReadme(p, book, e.Evidence.Identities, len(e.Evidence.Samples))
	for _, is := range e.Evidence.Samples {
		if err := s.sample(ctx, is, book.Devices[is.Sender], files); err != nil {
			return nil, 0, err
		}
	}
	if e.Evidence.Identities {
		if files[evidence.Who], err = s.who(ctx, book.Refs); err != nil {
			return nil, 0, err
		}
	}

	var objects []blob.Object
	for _, name := range slices.Sorted(maps.Keys(files)) {
		objects = append(objects, blob.Object{Key: name, Size: int64(len(files[name])), Modified: now})
	}
	wanted := map[string]bool{}
	for n := range book.Single {
		wanted[ledger.Key(n)] = true
	}
	first, last := ledger.Key(book.First), ledger.Key(book.Last)
	// An object between two blocks that is no block is taken too: the next block names it.
	blocks, err := s.blocks(ctx, ledger.Key(book.Head.N), func(key string) bool { return (key >= first && key <= last) || wanted[key] })
	if err != nil {
		return nil, 0, err
	}
	sums := map[string]hash.Hash{}
	archive, err := s.tar(ctx, e.ID, evidence.Archive, append(objects, blocks...), func(ctx context.Context, key string) (io.ReadCloser, error) {
		sum := sha512.New384()
		sums[key] = sum
		if data, ok := files[key]; ok {
			return summed{io.TeeReader(bytes.NewReader(data), sum), io.NopCloser(nil)}, nil
		}
		body, err := s.Sealed.Get(ctx, key)
		if err != nil {
			return nil, err
		}
		return summed{io.TeeReader(body, sum), body}, nil
	})
	if err != nil {
		return nil, 0, err
	}
	about := evidence.About{Origin: s.Origin, Tenant: s.Tenant, From: p.From, To: p.To, Made: now, Head: book.Head.Signed}
	for _, o := range append(objects, blocks...) {
		about.Files = append(about.Files, evidence.File{Name: o.Key, Hash: hashOf(sums[o.Key].Sum(nil)), Bytes: o.Size})
	}
	text, err := evidence.WriteManifest(about)
	if err != nil {
		return nil, 0, err
	}
	manifest, err := s.put(ctx, e.ID, evidence.Manifest, text)
	if err != nil {
		return nil, 0, err
	}
	return []domain.ExportFile{manifest, archive}, book.Head.N, nil
}

// summed is a body whose bytes are hashed while they are read.
type summed struct {
	io.Reader
	io.Closer
}

// sample adds the two export files of a stream. A stream that was deleted has only what the ledger says of it.
func (s *Service) sample(ctx context.Context, is domain.Sample, device string, files map[string][]byte) error {
	head, err := s.Runs.Stream(ctx, is.Sender, is.Stream)
	deleted := errs.Is(err, "stream_deleted")
	if err != nil && !deleted {
		return err
	}
	name := evidence.Samples + is.Sender + "/" + is.Stream
	if deleted {
		if device = cmp.Or(head.Device, device); device == "" {
			return errors.New("export: the sender of a deleted sample came after the period")
		}
		files[name+".vor.jsonl"], _, err = s.said(ctx, device, is.Stream, nil)
		return err
	}
	files[name+".jsonl"], files[name+".vor.jsonl"], _, err = s.both(ctx, is.Sender, head.Device, is.Stream)
	return err
}

// who opens the references. One that was erased has no opening.
func (s *Service) who(ctx context.Context, refs []string) ([]byte, error) {
	if s.Openings == nil {
		return nil, errors.New("export: nothing opens a reference")
	}
	var out strings.Builder
	for _, ref := range refs {
		openings, err := s.Openings.Openings(ctx, ref)
		if err != nil {
			return nil, err
		}
		lines, err := evidence.WriteWho(ref, openings)
		if err != nil {
			return nil, err
		}
		out.Write(lines)
	}
	return []byte(out.String()), nil
}
