// Package apitest is the test sender: a device that writes real logs with the Writer of go/record and posts them as
// batches. Only tests use it.
package apitest

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/aviary/go/recordsqlite"
	"github.com/iRavenIO/odin/pkg/ids"
)

// Sender is one device with its keys and its log.
type Sender struct {
	Device  string
	Signers []record.Signer
	// Ahead is added to the time of every record and seal, in microseconds.
	Ahead int64

	store  *recordsqlite.Store
	writer *record.Writer
	ticks  int64
}

// SignersOf gives the two keys that come from a seed, ML-DSA-87 first.
func SignersOf(t testing.TB, seed byte) []record.Signer {
	t.Helper()
	var out []record.Signer
	for _, alg := range []string{record.AlgMLDSA87, record.AlgECDSAP384} {
		size := 32
		if alg == record.AlgECDSAP384 {
			size = 48
		}
		s, err := record.NewSigner(alg, bytes.Repeat([]byte{seed}, size))
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, s)
	}
	return out
}

// NewSender makes a device with a log of its own. Its keys come from the seed, so two senders of one seed have the same.
func NewSender(t testing.TB, device string, seed byte) *Sender {
	t.Helper()
	store, err := recordsqlite.Open(filepath.Join(t.TempDir(), "log.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	s := &Sender{Device: device, Signers: SignersOf(t, seed), store: store}
	s.writer, err = record.NewWriter(context.Background(), record.WriterOptions{Store: store, SealEvery: 1, DeviceID: device,
		Keys: func() ([]record.Signer, error) { return s.Signers, nil },
		Clock: func() int64 {
			s.ticks++
			return time.Now().UnixMicro() + s.ticks + s.Ahead
		}})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// NewRun begins a run and gives its id. Its first record is the start marker.
func (s *Sender) NewRun(t testing.TB) string {
	t.Helper()
	return s.Run(t, "run_"+strings.ToUpper(strings.TrimPrefix(ids.New("run"), "run_")))
}

// Run begins the run of an id. Two logs of one device can so have a run of the same id with other records.
func (s *Sender) Run(t testing.TB, run string) string {
	t.Helper()
	if err := s.writer.NewRun(context.Background(), run); err != nil {
		t.Fatal(err)
	}
	if _, err := s.writer.Start(context.Background(), run, record.Start{HeartbeatSeconds: 60, NoPolicy: true},
		record.Actor{Kind: "system", VouchedBy: "cluster"}); err != nil {
		t.Fatal(err)
	}
	return run
}

// Add writes n records of a run.
func (s *Sender) Add(t testing.TB, run string, n int) {
	t.Helper()
	for i := range n {
		e := record.Event{Kind: "net", Origin: "host.gateway", Trust: "host", Outcome: "ok", Summary: fmt.Sprintf("GET example.com/%d", i)}
		if _, err := s.writer.Append(context.Background(), run, e); err != nil {
			t.Fatal(err)
		}
	}
}

// AddMany is Add for thousands of records: the log takes 250 of them in one write.
func (s *Sender) AddMany(t testing.TB, run string, n int) {
	t.Helper()
	for from := 0; from < n; from += 250 {
		events := make([]record.Event, min(250, n-from))
		for i := range events {
			events[i] = record.Event{Kind: "net", Origin: "host.gateway", Trust: "host", Outcome: "ok", Summary: fmt.Sprintf("GET example.com/%d", from+i)}
		}
		if _, err := s.writer.Append(context.Background(), run, events...); err != nil {
			t.Fatal(err)
		}
	}
}

// AddOf writes n records of a run, each with an attribute of that many bytes that no other record has.
func (s *Sender) AddOf(t testing.TB, run string, n, size int) {
	t.Helper()
	for range n {
		filler := make([]byte, size/2)
		_, _ = rand.Read(filler) // never fails
		e := record.Event{Kind: "net", Origin: "host.gateway", Trust: "host", Outcome: "ok", Summary: "GET example.com",
			Attrs: record.ObjectValue(record.Field("filler", record.TextValue(hex.EncodeToString(filler))))}
		if _, err := s.writer.Append(context.Background(), run, e); err != nil {
			t.Fatal(err)
		}
	}
}

// Seal writes a heartbeat, which the log seals, and gives its sequence.
func (s *Sender) Seal(t testing.TB, run string) int64 {
	t.Helper()
	w, err := s.writer.Heartbeat(context.Background(), run)
	if err != nil {
		t.Fatal(err)
	}
	return w.Seq
}

// Lines gives the stored bytes of the records from first to last, and the seals that claim a record of that stretch.
func (s *Sender) Lines(t testing.TB, run string, first, last int64) (records, seals [][]byte) {
	t.Helper()
	err := s.store.View(context.Background(), func(r record.Reader) error {
		for one, err := range r.Records(run, first) {
			if err != nil {
				return err
			}
			if one.Seq > last {
				break
			}
			records = append(records, bytes.Clone(one.Bytes))
		}
		for seal, err := range r.SealsBetween(run, first-1, last) {
			if err != nil {
				return err
			}
			seals = append(seals, bytes.Clone(seal))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(records)) != last-first+1 {
		t.Fatalf("the log has %d records from %d to %d", len(records), first, last)
	}
	return records, seals
}

// Batch gives the body of a batch with the records from first to last and their seals.
func (s *Sender) Batch(t testing.TB, run string, first, last int64) []byte {
	t.Helper()
	records, seals := s.Lines(t, run, first, last)
	return Body(s.Device, run, first, records, seals)
}

// Delete ends a run and writes its tombstone into the installation log of the device.
// End ends the run, which seals it and the installation log, and gives the number of its last record.
func (s *Sender) End(t testing.TB, run string) int64 {
	t.Helper()
	w, err := s.writer.End(context.Background(), run, record.End{State: "completed"})
	if err != nil {
		t.Fatal(err)
	}
	return w.Seq
}

// Keys gives the public keys of the sender.
func (s *Sender) Keys() record.Keys {
	var keys []record.PublicKey
	for _, signer := range s.Signers {
		keys = append(keys, signer.Public())
	}
	return record.KeysOf(keys...)
}

func (s *Sender) Delete(t testing.TB, run string) {
	t.Helper()
	if _, err := s.writer.End(context.Background(), run, record.End{State: "completed"}); err != nil {
		t.Fatal(err)
	}
	if err := s.writer.Delete(context.Background(), run, "a test"); err != nil {
		t.Fatal(err)
	}
}

// Entries gives the entries of the installation log from first to last, or to the newest with last 0, and the seals that
// claim one of them.
func (s *Sender) Entries(t testing.TB, first, last int64) (entries []record.InstallEntry, seals [][]byte) {
	t.Helper()
	err := s.store.View(context.Background(), func(r record.Reader) error {
		for one, err := range r.Entries(record.EntryQuery{From: first}) {
			if err != nil {
				return err
			}
			if last > 0 && one.ID > last {
				break
			}
			one.Body = bytes.Clone(one.Body)
			entries = append(entries, one)
		}
		if len(entries) == 0 {
			return nil
		}
		for seal, err := range r.SealsBetween("", first-1, entries[len(entries)-1].ID) {
			if err != nil {
				return err
			}
			seals = append(seals, bytes.Clone(seal))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return entries, seals
}

// EntryLine gives the line of an entry as Aviary's export file has it.
func EntryLine(e record.InstallEntry) []byte {
	line := map[string]any{"schema": InstallSchema, "id": e.ID, "kind": e.Kind, "ts": e.Ts,
		"body": base64.StdEncoding.EncodeToString(e.Body), "hash": e.Hash, "prev_hash": e.Prev}
	if e.RunID != nil {
		line["run_id"] = *e.RunID
	}
	out, _ := json.Marshal(line)
	return out
}

// InstallBatch gives the body of a batch with the entries of the installation log from first to last, or to the newest
// with last 0, and their seals.
func (s *Sender) InstallBatch(t testing.TB, first, last int64) []byte {
	t.Helper()
	entries, seals := s.Entries(t, first, last)
	lines := make([][]byte, len(entries))
	for i, e := range entries {
		lines[i] = EntryLine(e)
	}
	return BodyOf(s.Device, record.StreamInstall, InstallSchema, first, lines, seals)
}

// InstallSchema is the record schema of an installation log.
const InstallSchema = "aviary-install/v1"

// Body puts a batch of a run together as it is posted: the header, the records, the seals, each on a line.
func Body(device, stream string, first int64, records, seals [][]byte) []byte {
	return BodyOf(device, stream, record.Schema, first, records, seals)
}

// BodyOf is Body for the records of any schema.
func BodyOf(device, stream, schema string, first int64, records, seals [][]byte) []byte {
	var out bytes.Buffer
	fmt.Fprintf(&out, `{"schema":"vor-batch/v1","device_id":"%s","stream":"%s","record_schema":"%s","first":%d,"records":%d,"seals":%d}`+"\n",
		device, stream, schema, first, len(records), len(seals))
	for _, r := range records {
		out.Write(r)
		out.WriteByte('\n')
	}
	for _, seal := range seals {
		fmt.Fprintf(&out, `{"schema":"aviary-seal/v1","bytes":"%s"}`+"\n", base64.StdEncoding.EncodeToString(seal))
	}
	return out.Bytes()
}

// Rekey gives the device other keys and seals the heads of its runs with them.
func (s *Sender) Rekey(t testing.TB, next []record.Signer, runs ...string) {
	t.Helper()
	s.Signers = next
	for _, run := range runs {
		if err := s.writer.Reseal(context.Background(), run); err != nil {
			t.Fatal(err)
		}
	}
}
