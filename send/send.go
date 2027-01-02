// Package send keeps a sealed log of the acts of a service, or of an agent, and brings it to Vör.
//
//	s, err := send.Open("/var/lib/billing/vor", "https://odin.example.com", send.TokenFile("/run/vor.token"), send.Options{Source: "billing"})
//	_, err = s.Enrol(ctx, "billing", "service")
//	go s.Run(ctx)
//	err = s.Append(send.Event{Action: "invoice.sent", Targets: []record.Target{{Type: "invoice", ID: "4711"}}})
//
// Append writes to the folder and returns when the record is on the disk. Run seals what is new, sends it and keeps the
// receipt. While Vör does not answer the records wait in the folder. Nothing counts as held without a receipt.
//
// The two private keys lie in the folder, readable by its owner only. A key in a file is weaker than one in the secure
// hardware of a device: who can read the folder can seal records in the name of this sender.
//
// The package imports the standard library and go/record, and nothing of Odin.
package send

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/event"
)

var (
	// ErrInUse says that another program has the folder open.
	ErrInUse = errors.New("send: another program uses the folder")
	// ErrClosed says that the sender was closed.
	ErrClosed = errors.New("send: the sender is closed")
)

const (
	batchRecords = 2000
	batchBytes   = 4 << 20
	// pace is the time between two batches. Vör takes 120 in a minute.
	pace        = 550 * time.Millisecond
	firstPause  = time.Second
	longPause   = time.Minute
	lookEvery   = time.Hour
	mostStreams = 100
	// gone is the code of a stream that Vör lost and this folder does not have any more.
	gone = "records_gone"
)

// Options are what most senders leave empty.
type Options struct {
	// Source names the system whose acts these are, in every record that names no other. Empty: "vor-send".
	Source string
	// Audience is the base address of the installation when Vör is reached under another one. Empty: the address.
	Audience string
	// ReceiptKeys are the ids of the two keys of Vör, from the owner of the installation. With them a receipt counts only
	// when both keys signed it. Empty: the signatures are not looked at, and the receipt is kept for whoever does.
	ReceiptKeys []string
	// Gather is how long Run waits for more records before it sends. 0: one second.
	Gather time.Duration
	// Keep is how long records stay in the folder after Vör holds them, so that they can be sent again when Vör loses its
	// newest part. 0: 30 days.
	Keep time.Duration
	// Problem is told of each failure to send. Run goes on after it. It must not call the sender.
	Problem func(error)
	// Client sends the requests. Nil: one with a limit of a minute that follows no redirect.
	Client *http.Client
}

// Event is one act. Only Action is needed.
type Event struct {
	// Action is a dotted name in lower case: user.sign-in.
	Action string
	// Outcome is ok, error, blocked or running. Empty: ok.
	Outcome string
	// Ts is when it happened. Zero: now.
	Ts time.Time
	// Source is the system that the event is from, and SourceID its id there.
	Source, SourceID string
	// Trust is service for an act of the sender itself, or relayed for the word of another system, which needs Source and
	// SourceID. Empty: service.
	Trust   string
	Actor   *record.Actor
	Targets []record.Target
	// Attrs is an object, or nothing.
	Attrs record.Value
}

// Stopped is a stream that Vör takes no more of. Its records stay in the folder, and later ones go into another stream.
type Stopped struct {
	// Code says why: stream_fork when Vör holds other records of it, which happens after a folder came back from a copy.
	Code string `json:"code"`
	// From is the first record that is not held, as far as this sender knows.
	From int64 `json:"from"`
}

// Sender is the log of one folder. Several goroutines may use it.
type Sender struct {
	dir, address, audience, device, source string
	credential                             Credential
	client                                 *http.Client
	signers                                []record.Signer
	receiptKeys                            []string
	gather, keep                           time.Duration
	problem                                func(error)
	now                                    func() time.Time
	locked                                 *os.File
	kick                                   chan struct{}

	// sending is held by whoever sends, and guards the fields that only a sending touches.
	sending   sync.Mutex
	published record.Keys
	most      int
	looked    time.Time
	sent      time.Time

	mu    sync.Mutex
	log   *disk
	state sentState
}

// sentState is the file that says how far Vör holds the log.
type sentState struct {
	Schema  string             `json:"schema"`
	Stream  string             `json:"stream"`
	Seq     int64              `json:"seq"`
	Hash    string             `json:"hash,omitempty"`
	Receipt json.RawMessage    `json:"receipt,omitempty"`
	Stopped map[string]Stopped `json:"stopped,omitempty"`

	held place
}

type keyFile struct {
	Schema string      `json:"schema"`
	Device string      `json:"device_id"`
	Keys   []keyInFile `json:"keys"`
}

type keyInFile struct {
	Alg     string `json:"alg"`
	Private []byte `json:"private"`
}

const (
	keySchema  = "vor-send-keys/v1"
	sentSchema = "vor-send-state/v1"
)

// Open opens the log in a folder, and makes it with new keys when it is not there. One program at a time uses a folder.
func Open(dir, address string, credential Credential, o Options) (*Sender, error) {
	if credential == nil {
		return nil, errors.New("send: there is no credential")
	}
	s := &Sender{dir: dir, address: strings.TrimRight(address, "/"), audience: strings.TrimRight(o.Audience, "/"), source: o.Source,
		credential: credential, client: o.Client, receiptKeys: o.ReceiptKeys, gather: o.Gather, keep: o.Keep, problem: o.Problem,
		now: time.Now, kick: make(chan struct{}, 1), most: batchRecords}
	if s.audience == "" {
		s.audience = s.address
	}
	if s.source == "" {
		s.source = "vor-send"
	}
	if s.gather <= 0 {
		s.gather = time.Second
	}
	if s.keep <= 0 {
		s.keep = 30 * 24 * time.Hour
	}
	if s.problem == nil {
		s.problem = func(error) {}
	}
	if s.client == nil {
		s.client = &http.Client{Timeout: time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	var err error
	if s.locked, err = lock(dir); err != nil {
		return nil, err
	}
	if err = s.load(); err != nil {
		_ = s.locked.Close()
		return nil, err
	}
	return s, nil
}

func (s *Sender) load() error {
	if err := s.keys(); err != nil {
		return err
	}
	var err error
	if s.log, err = openDisk(s.dir, s.device); err != nil {
		return err
	}
	b, err := os.ReadFile(s.statePath())
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if json.Unmarshal(b, &s.state) != nil || s.state.Schema != sentSchema {
		return fmt.Errorf("%w: %s cannot be read", ErrDamaged, filepath.Base(s.statePath()))
	}
	s.state.held = place{Stream: s.state.Stream, Seq: s.state.Seq}
	if s.state.Seq > 0 {
		var ok bool
		if s.state.held.Hash, ok = record.ParseHash(s.state.Hash); !ok {
			return fmt.Errorf("%w: %s names no hash", ErrDamaged, filepath.Base(s.statePath()))
		}
	}
	// A log that ends before what is held lost its end, for example to somebody who put an older copy of it here. What came
	// next would be a second history.
	if h := s.log.head; h.Stream < s.state.Stream || h.Stream == s.state.Stream && h.Seq < s.state.Seq {
		return fmt.Errorf("%w: it ends before what Vör holds", ErrDamaged)
	}
	return nil
}

func (s *Sender) statePath() string { return filepath.Join(s.dir, "state.json") }

// keys reads the keys of the folder, or makes them.
func (s *Sender) keys() error {
	path := filepath.Join(s.dir, "keys.json")
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		if b, err = s.newKeys(path); err != nil {
			return err
		}
	}
	if err != nil {
		return err
	}
	var f keyFile
	if json.Unmarshal(b, &f) != nil || f.Schema != keySchema || len(f.Keys) != 2 {
		return fmt.Errorf("%w: keys.json cannot be read", ErrDamaged)
	}
	if is, err := os.Stat(path); err != nil {
		return err
	} else if is.Mode().Perm()&0o077 != 0 {
		return errors.New("send: others can read keys.json: its mode has to be 0600")
	}
	s.device = f.Device
	for _, k := range f.Keys {
		signer, err := record.NewSigner(k.Alg, k.Private)
		if err != nil {
			return fmt.Errorf("%w: a key in keys.json is none", ErrDamaged)
		}
		s.signers = append(s.signers, signer)
	}
	return nil
}

func (s *Sender) newKeys(path string) ([]byte, error) {
	// A log without its keys is not begun again: the old records could never be sealed.
	if left, err := filepath.Glob(filepath.Join(s.dir, "run_*.log")); err != nil || len(left) > 0 {
		return nil, fmt.Errorf("%w: there are records and no keys", ErrDamaged)
	}
	f := keyFile{Schema: keySchema, Device: uuid(4, s.now())}
	for _, k := range []struct {
		alg  string
		size int
	}{{record.AlgMLDSA87, 32}, {record.AlgECDSAP384, 48}} {
		for {
			private := make([]byte, k.size)
			_, _ = rand.Read(private) // never fails
			// A number of P-384 is below the order of the curve, which nearly every one of 48 random bytes is.
			if _, err := record.NewSigner(k.alg, private); err == nil {
				f.Keys = append(f.Keys, keyInFile{k.alg, private})
				break
			}
		}
	}
	b, err := json.Marshal(f)
	if err != nil {
		return nil, err
	}
	return b, replace(path, b)
}

// DeviceID is the name of this sender in every record.
func (s *Sender) DeviceID() string { return s.device }

// KeyIDs are the ids of the two public keys. Whoever approves the sender compares them.
func (s *Sender) KeyIDs() []string {
	var out []string
	for _, k := range s.signers {
		out = append(out, k.Public().ID())
	}
	return out
}

// Append writes events to the log, all or none of them, and returns when they are on the disk. An error that is
// record.ErrRefused says that one of them cannot be a record. When the program ends within Append, some may be there and
// some not: a SourceID tells which.
func (s *Sender) Append(events ...Event) error {
	if len(events) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.log.broken != nil {
		return s.log.broken
	}
	now, at := s.now(), s.log.head
	var lines [][]byte
	_, stopped := s.state.Stopped[at.Stream]
	if at.Stream == "" || stopped || at.Seq > 0 && at.Seq+int64(len(events)) > perStream {
		before := at
		at = place{Stream: newStream(now, before.Stream)}
		if before.Stream != "" {
			// The new stream names where the old one ended, so nobody can take away the end of the old one unseen.
			joins := Event{Action: "stream.continued", Targets: []record.Target{{Type: "stream", ID: before.Stream}},
				Attrs: record.ObjectValue(record.Field("seq", record.WholeValue(before.Seq)), record.Field("head", record.TextValue(before.Hash.String())))}
			events = append([]Event{joins}, events...)
		}
	}
	for i, e := range events {
		if path, _ := event.Check(e.Action, e.Attrs); path != "" {
			return fmt.Errorf("event %d of %d: %w: %s of %s", i+1, len(events), record.ErrRefused, path, e.Action)
		}
		made, err := s.record(e, now, at).Make()
		if err != nil {
			return fmt.Errorf("event %d of %d: %w", i+1, len(events), err)
		}
		lines = append(lines, made.Bytes)
		at.Seq, at.Hash = at.Seq+1, made.Hash
	}
	if err := s.log.add(at.Stream, lines, at); err != nil {
		return err
	}
	select {
	case s.kick <- struct{}{}:
	default:
	}
	return nil
}

func (s *Sender) record(e Event, now time.Time, before place) record.ServiceEvent {
	or := func(text, otherwise string) string {
		if text == "" {
			return otherwise
		}
		return text
	}
	out := record.ServiceEvent{DeviceID: s.device, EventID: uuid(7, now), Stream: before.Stream, Seq: before.Seq + 1, Prev: before.Hash,
		Ts: now.UnixMicro(), SeenTs: now.UnixMicro(), Action: e.Action, Outcome: or(e.Outcome, "ok"), Trust: or(e.Trust, record.TrustService),
		Source: e.Source, SourceID: e.SourceID, Actor: e.Actor, Targets: e.Targets, Attrs: e.Attrs}
	if !e.Ts.IsZero() {
		out.Ts = e.Ts.UnixMicro()
	}
	if out.Trust == record.TrustService {
		out.Source = or(out.Source, s.source)
	}
	return out
}

func (s *Sender) isStopped(stream string) bool {
	_, ok := s.state.Stopped[stream]
	return ok
}

// Waiting is how many records have no receipt yet. Those of a stopped stream do not count.
func (s *Sender) Waiting() (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.log.waiting(s.state.held, s.isStopped)
}

// Stopped gives the streams that Vör takes no more of.
func (s *Sender) Stopped() map[string]Stopped {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]Stopped{}
	for k, v := range s.state.Stopped {
		out[k] = v
	}
	return out
}

// Receipt is the newest receipt as Vör gave it, or nil. Its header names the block before it, so it stands for all the
// earlier ones.
func (s *Sender) Receipt() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]byte(nil), s.state.Receipt...)
}

// save writes the state. The caller holds the lock.
func (s *Sender) save(next sentState) error {
	next.Schema, next.Stream, next.Seq, next.Hash = sentSchema, next.held.Stream, next.held.Seq, ""
	if next.held.Seq > 0 {
		next.Hash = next.held.Hash.String()
	}
	b, err := json.Marshal(next)
	if err == nil {
		err = replace(s.statePath(), b)
	}
	if err == nil {
		s.state = next
	}
	return err
}

// next gives the records that are sent next.
func (s *Sender) next() (lines [][]byte, last place, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.log.broken == ErrClosed {
		return nil, last, ErrClosed
	}
	from := s.state.held
	for {
		var stream string
		stream, lines, last, err = s.log.after(from, s.most, batchBytes)
		if err != nil || len(lines) == 0 || !s.isStopped(stream) {
			return lines, last, err
		}
		from = place{Stream: stream, Seq: math.MaxInt64}
	}
}

// step sends one batch, or nothing when there is nothing new.
func (s *Sender) step(ctx context.Context) (more bool, err error) {
	if s.now().Sub(s.looked) >= lookEvery {
		if err := s.look(ctx); err != nil {
			return true, err
		}
		s.looked = s.now()
	}
	lines, last, err := s.next()
	if err != nil || len(lines) == 0 {
		return false, err
	}
	if err := sleep(ctx, pace-time.Since(s.sent)); err != nil {
		return true, err
	}
	got, err := s.batch(ctx, lines, last)
	s.sent = time.Now()
	var no *Refusal
	if errors.As(err, &no) {
		switch {
		case no.Code == "batch_too_large" && len(lines) > 1:
			s.most = len(lines) / 2
			return true, nil
		case no.Code == "stream_gap":
			if err := s.back(last.Stream, no.have.Seq, no.have.Hash); err != nil {
				return true, err
			}
			s.looked = time.Time{} // Vör lost something, perhaps of other streams too
			return true, nil
		case no.Code == "stream_fork", no.Code == "stream_deleted",
			no.Code == "batch_refused" && (no.Reason == "link" || no.Reason == "hash" || no.Reason == "member"):
			if stop := s.stop(last.Stream, no.Code, last.Seq-int64(len(lines))+1); stop != nil {
				return true, stop
			}
			s.problem(err)
			return true, nil
		}
	}
	if err != nil {
		return true, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.state
	now.held, now.Receipt = last, got
	if err := s.save(now); err != nil {
		return true, err
	}
	return true, s.log.drop(last, s.now().Add(-s.keep), s.isStopped)
}

// back goes to the record that Vör holds of a stream, so that the later ones are sent again.
func (s *Sender) back(stream string, seq int64, hash string) error {
	s.mu.Lock()
	at, there, err := s.log.at(stream, seq)
	if err == nil && there && (seq == 0 || at.Hash.String() == hash) {
		defer s.mu.Unlock()
		now := s.state
		now.held = at
		return s.save(now)
	}
	s.mu.Unlock()
	if err != nil {
		return err
	}
	code := gone
	if there {
		code = "stream_fork"
	}
	if err := s.stop(stream, code, seq+1); err != nil {
		return err
	}
	s.problem(fmt.Errorf("send: %s goes no further: %s", stream, code))
	return nil
}

func (s *Sender) stop(stream, code string, from int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.state
	now.Stopped = map[string]Stopped{stream: {Code: code, From: from}}
	for k, v := range s.state.Stopped {
		now.Stopped[k] = v
	}
	return s.save(now)
}

// look asks whether Vör still holds what it gave a receipt for, and goes back to the first record that it lost. Vör loses the
// newest part when its store came back from an older copy and its owner accepted that.
func (s *Sender) look(ctx context.Context) error {
	s.mu.Lock()
	held, kept, err := s.state.held, []place(nil), error(nil)
	var known receipt
	_ = json.Unmarshal(s.state.Receipt, &known)
	if held.Stream != "" {
		kept, err = s.log.ends(held)
	}
	var streams []string
	for _, p := range kept {
		if !s.isStopped(p.Stream) {
			streams = append(streams, p.Stream)
		}
	}
	s.mu.Unlock()
	if err != nil || len(streams) == 0 {
		return err
	}
	streams = streams[max(0, len(streams)-mostStreams):]
	stands, err := s.heads(ctx, streams, known.Header)
	if err != nil {
		return err
	}
	has := map[string]standing{}
	for _, is := range stands {
		has[is.Stream] = is
	}
	for _, p := range kept {
		is, asked := has[p.Stream]
		if asked && !is.Forked && !is.Deleted && is.Seq < p.Seq {
			return s.back(p.Stream, is.Seq, is.Hash)
		}
	}
	return nil
}

// Flush sends until everything has a receipt. After a failure it waits and tries again, until ctx ends. Its error names
// the last failure.
func (s *Sender) Flush(ctx context.Context) error {
	s.sending.Lock()
	defer s.sending.Unlock()
	pause := firstPause
	for {
		more, err := s.step(ctx)
		if err == nil {
			if !more {
				return nil
			}
			pause = firstPause
			continue
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, ErrClosed) || errors.Is(err, ErrDamaged) {
			return err
		}
		s.problem(err)
		wait := pause
		var no *Refusal
		if errors.As(err, &no) {
			wait = max(wait, no.After)
		}
		if sleep(ctx, wait) != nil {
			return errors.Join(ctx.Err(), err)
		}
		pause = min(2*pause, longPause)
	}
}

// Run sends what is new until ctx ends. It gives an error when the folder is damaged or the sender was closed, and else nil.
func (s *Sender) Run(ctx context.Context) error {
	look := time.NewTicker(lookEvery)
	defer look.Stop()
	for {
		if err := s.Flush(ctx); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-look.C:
		case <-s.kick:
			if sleep(ctx, s.gather) != nil {
				return nil
			}
		}
	}
}

func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Close lets go of the folder. What has no receipt yet stays there for the next Open.
func (s *Sender) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.log.broken == ErrClosed {
		return nil
	}
	s.log.close()
	return s.locked.Close()
}
