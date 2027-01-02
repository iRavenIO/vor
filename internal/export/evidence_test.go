package export

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/verify"
)

// deleted is a world in which the run was deleted.
type deleted struct{ *world }

func (deleted) Stream(context.Context, string, string) (domain.StreamHead, error) {
	return domain.StreamHead{Stream: domain.Stream{Device: device}}, errs.New("stream_deleted")
}

// openings is who the references are. Nobody else is known.
type openings map[string]string

func (o openings) Openings(_ context.Context, ref string) ([]record.Value, error) {
	if o[ref] == "" {
		return nil, nil
	}
	return []record.Value{record.ObjectValue(text("name", o[ref]))}, nil
}

func packed(t *testing.T) (*world, *Service, domain.EvidenceAsked) {
	t.Helper()
	w, s := newService(t)
	for i, b := range w.blocks {
		b.At = int64(i+1) * 10
	}
	w.blocks[3].Entries = append(w.blocks[3].Entries, entry(t, text("kind", "later"), text("who", "vp_0000000000000000000000000a"), text("whom", "vp_0000000000000000000000000b")))
	s.SilentDays = func() int64 { return 14 }
	return w, s, domain.EvidenceAsked{From: 1, To: 100}
}

// unpacked gives the files of a package, each held against the manifest.
func (w *world) unpacked(id string) map[string][]byte {
	w.t.Helper()
	row := w.rows[id]
	require.Equal(w.t, domain.ExportMade, row.State)
	require.Len(w.t, row.Files, 2)
	require.Equal(w.t, [2]string{"manifest.json", "evidence.tar"}, [2]string{row.Files[0].Name, row.Files[1].Name})
	for _, f := range row.Files {
		require.Equal(w.t, sha384(w.files[f.Key]), f.Hash)
	}
	require.Equal(w.t, row.Files[0].Hash, w.sent[len(w.sent)-1].File, "the ledger names the manifest")
	var manifest struct {
		Schema string
		Files  []struct {
			Name, Sha384 string
			Bytes        int
		}
	}
	require.NoError(w.t, json.Unmarshal(w.files[row.Files[0].Key], &manifest))
	require.Equal(w.t, "vor-package/v1", manifest.Schema)
	out := map[string][]byte{}
	for in := tar.NewReader(bytes.NewReader(w.files[row.Files[1].Key])); ; {
		h, err := in.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(w.t, err)
		out[h.Name], err = io.ReadAll(in)
		require.NoError(w.t, err)
	}
	require.Len(w.t, manifest.Files, len(out))
	for _, f := range manifest.Files {
		require.Equal(w.t, [2]any{sha384(out[f.Name]), len(out[f.Name])}, [2]any{f.Sha384, f.Bytes}, f.Name)
	}
	return out
}

// A package holds the lists, the blocks as they are stored, the samples and the openings, each with its hash.
func TestEvidence_ThePackage(t *testing.T) {
	w, s, asked := packed(t)
	run := w.held.Run.RunID
	asked.Samples, asked.Identities = []domain.Sample{{Sender: sender, Stream: run}}, true
	s.Openings = openings{"vp_0000000000000000000000000a": "Anna"}
	e, err := s.AskEvidence(t.Context(), anna, asked)
	require.NoError(t, err)
	require.Empty(t, w.files)
	w.run()
	files := w.unpacked(e.ID)
	for n := int64(1); n <= 4; n++ {
		require.Equal(t, w.sealed[ledger.Key(n)], files[ledger.Key(n)])
	}
	sample := "samples/" + sender + "/" + run
	require.NotEmpty(t, files[sample+".jsonl"])
	require.NotEmpty(t, files[sample+".vor.jsonl"])
	require.Equal(t, `{"opening":{"name":"Anna"},"ref":"vp_0000000000000000000000000a"}`+"\n", string(files["who.jsonl"]), "the other was erased")
	require.Contains(t, string(files["README.txt"]), "who.jsonl")
}

// Of a deleted stream there is what the ledger says of it, and nothing of what its records said.
func TestEvidence_ADeletedSample(t *testing.T) {
	w, s, asked := packed(t)
	s.Runs = deleted{w}
	run := w.held.Run.RunID
	asked.Samples = []domain.Sample{{Sender: sender, Stream: run}}
	e, err := s.AskEvidence(t.Context(), anna, asked)
	require.NoError(t, err)
	w.run()
	files := w.unpacked(e.ID)
	names := slices.DeleteFunc(slices.Sorted(maps.Keys(files)), func(n string) bool { return !strings.HasPrefix(n, "samples/") })
	require.Equal(t, []string{"samples/" + sender + "/" + run + ".vor.jsonl"}, names)
	require.NotContains(t, files, "who.jsonl")
}

func TestEvidence_WhatIsRefused(t *testing.T) {
	w, s, asked := packed(t)
	run := w.held.Run.RunID
	many := make([]domain.Sample, MostSamples+1)
	for name, is := range map[string]struct {
		samples []domain.Sample
		code    string
	}{
		"too many":       {many, "invalid_request"},
		"twice":          {[]domain.Sample{{Sender: sender, Stream: run}, {Sender: sender, Stream: run}}, "invalid_request"},
		"no run":         {[]domain.Sample{{Sender: sender, Stream: record.StreamInstall}}, "invalid_request"},
		"another sender": {[]domain.Sample{{Sender: "snd_01jabcdefghjkmnpqrstvwxyz1", Stream: run}}, "sender_not_found"},
	} {
		asked.Samples = is.samples
		_, err := s.AskEvidence(t.Context(), anna, asked)
		require.Equal(t, is.code, code(err), name)
	}
	w.records = verify.MaxRecords + 1
	asked.Samples = []domain.Sample{{Sender: sender, Stream: run}}
	_, err := s.AskEvidence(t.Context(), anna, asked)
	require.Equal(t, "export_too_large", code(err))
	require.Empty(t, w.rows)
}
