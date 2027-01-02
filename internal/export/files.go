// Package export makes the files with which somebody takes a run, or the whole ledger, out of Vör to check it elsewhere.
package export

import (
	"archive/tar"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/verify"
)

const (
	// EvidenceSchema names the form of the evidence file, and EvidenceForm is its number in forms.txt.
	EvidenceSchema = "vor-evidence/v1"
	EvidenceForm   = 1
	// epoch is the kind of the entry that begins an epoch of the ledger: it names the keys that sign the blocks.
	epoch = "epoch"
)

// RunFile writes a run in the export format of the log, from the bytes that Vör holds, and tells whether the run has
// ended. A run that has not ended, or that has a fault, is written all the same, and its header says so.
func RunFile(w io.Writer, run verify.Run, keys []record.PublicKey, lines [][]byte, now time.Time) (ended bool, err error) {
	stored := func(yield func(record.Stored) bool) {
		for _, line := range lines {
			if !yield(record.Stored{Bytes: line}) {
				return
			}
		}
	}
	said := record.Log{RunID: run.RunID, Schema: verify.SchemaOf(slices.Values(lines)), DeviceID: run.DeviceID, Records: stored, Seals: run.Seals, Install: run.Install, Keys: run.Keys,
		Policy: run.Policy}.Verify()
	// A run without an end is live as far as Vör knows: the device may still be writing.
	ended = true
	var faults record.Faults
	for _, f := range said.Faults {
		if f.Kind == record.FaultNotEnded {
			ended = false
			continue
		}
		faults = append(faults, f)
	}
	content := record.ExportContent{RunID: run.RunID, DeviceID: run.DeviceID, Records: stored, Keys: keys, Seals: run.Seals,
		Install: run.Install, Live: !ended, VerifiedAt: now, Faults: faults, Force: !ended || len(faults) > 0}
	return ended, content.Write(w)
}

// About is what the first line of an evidence file says.
type About struct {
	Origin, Tenant, Device, Stream string
	Made                           time.Time
	// Around are the numbers of the blocks that join the time stamps around the run to its receipts. Each is shown, if only
	// with its header, and so are the time stamps in them.
	Around map[int64]bool
}

// Concerns tells whether an entry is about a sender or about one of its streams: the run, or the installation log. Who
// read a stream is no part of what is said of it.
func Concerns(e ledger.Entry, device, stream string) bool {
	text := func(name string) string { t, _ := e.Value.Get(name).Text(); return t }
	of := text("stream")
	return e.Kind != ledger.KindAccess && text("device_id") == device && (of == "" || of == stream || of == record.StreamInstall)
}

// Evidence writes the evidence file of a run: what the ledger says of it, in the blocks as they were signed. blocks are
// in order. Of them it writes each that holds an entry about the sender or the stream, the block that began the epoch
// of the first of these, each that begins an epoch after it, and those around the run. An epoch entry holds the keys that
// sign the blocks, so a reader that is given only the ids of the keys can check every header. Every hash of a block's
// entries is written, and of the entries themselves the lines that concern the run or begin the epoch, and the time stamps
// around the run. The last line is the newest signed header.
func Evidence(w io.Writer, about About, blocks []*ledger.Block, head *ledger.Block) error {
	out := json.NewEncoder(w)
	out.SetEscapeHTML(false)
	if err := out.Encode(map[string]any{"schema": EvidenceSchema, "origin": about.Origin, "tenant": about.Tenant, "device_id": about.Device,
		"stream": about.Stream, "made_at": about.Made.UTC().Format(time.RFC3339)}); err != nil {
		return err
	}
	// before is the line of the newest block that began an epoch, until a block concerns the run.
	var before map[string]any
	began := false
	for _, b := range blocks {
		hashes, lines, concerns := make([]string, len(b.Entries)), []string{}, about.Around[b.N]
		for i, e := range b.Entries {
			hashes[i] = e.Hash.String()
			if Concerns(e, about.Device, about.Stream) {
				lines, concerns = append(lines, string(e.Line)), true
			} else if e.Kind == epoch || (e.Kind == ledger.KindTimestamp && about.Around[b.N]) {
				lines = append(lines, string(e.Line))
			}
		}
		if len(lines) == 0 && !concerns {
			continue
		}
		line := map[string]any{"header": base64.StdEncoding.EncodeToString(b.Signed), "entry_hashes": hashes, "entries": lines}
		if !began && !concerns {
			before = line
			continue
		}
		if !began && before != nil {
			if err := out.Encode(before); err != nil {
				return err
			}
		}
		began = true
		if err := out.Encode(line); err != nil {
			return err
		}
	}
	if head == nil {
		return errors.New("export: the ledger has no block")
	}
	return out.Encode(map[string]string{"head": base64.StdEncoding.EncodeToString(head.Signed)})
}

// block is the size of a block of a tar file.
const block = 512

// TarSize gives the size of the tar file that Tar writes for these objects.
func TarSize(objects []blob.Object) int64 {
	size := int64(2 * block)
	for _, o := range objects {
		size += block + (o.Size+block-1)/block*block
	}
	return size
}

// Tar writes the objects into one tar file, each under its name, not compressed. An object that has another size than
// the list says ends it with an error: the size of the file was told before.
func Tar(ctx context.Context, w io.Writer, objects []blob.Object, get func(ctx context.Context, key string) (io.ReadCloser, error)) error {
	out := tar.NewWriter(w)
	for _, o := range objects {
		if err := out.WriteHeader(&tar.Header{Name: o.Key, Size: o.Size, Mode: 0o444, ModTime: o.Modified.UTC().Truncate(time.Second),
			Format: tar.FormatUSTAR}); err != nil {
			return err
		}
		body, err := get(ctx, o.Key)
		if err != nil {
			return err
		}
		n, err := io.Copy(out, io.LimitReader(body, o.Size+1))
		_ = body.Close()
		if err != nil {
			return err
		}
		if n != o.Size {
			return errors.New("export: an object of the ledger has another size than its list says")
		}
	}
	return out.Close()
}
