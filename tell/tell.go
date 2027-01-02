// Package tell brings the acts of a service of Odin to Vör, with the package send.
//
//	t, err := tell.New(tell.Options{Service: "billing", Dir: dir, Address: base, Credential: send.TokenFile(file), Install: installed})
//	go t.Run(ctx)
//	err = t.Around(ctx, send.Event{Action: "invoice.sent"}, func(end *send.Event) error { return store.Save(ctx, invoice) })
//	t.After(ctx, send.Event{Action: "invoice.read"})
//
// Whether the installation has Vör is read, and never guessed. Without it nothing is written and no folder is made.
package tell

import (
	"context"
	"crypto/rand"
	"errors"
	"sync"
	"time"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/install"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/send"
)

// NotRecorded is the code of an act that was not done because it could not be recorded first. Its detail cause is one of
// the causes below.
const NotRecorded = "act_not_recorded"

const (
	// CauseUnknown says that nobody can tell whether the installation has Vör.
	CauseUnknown = "installation_unknown"
	// CauseFull says that as many records wait for Vör as may.
	CauseFull = "too_many_waiting"
	// CauseDisk says that the record could not be written.
	CauseDisk = "not_written"
)

func init() {
	errs.Register(NotRecorded, 503, "This act must be recorded first, and it could not be. It was not done.")
}

// Most is how many records may wait for Vör when Options say nothing.
const Most = 100_000

const (
	product    = "vor"
	lookEvery  = 5 * time.Second
	retryEvery = 30 * time.Second
)

// Options say who tells, and where the records wait.
type Options struct {
	// Service names the service in each record, and in the list of senders.
	Service string
	// Dir is a folder of this copy of the service alone, and outlives the program: the keys of the sender lie in it, and the
	// records that wait.
	Dir string
	// Address is where Vör is reached. Audience is the public address of the installation when it is another one.
	Address, Audience string
	Credential        send.Credential
	// Install is the reader of the record of the installation.
	Install interface {
		State(ctx context.Context) (install.State, error)
	}
	// Most is how many records may wait for Vör before an act that must be recorded is refused. Nil: Most.
	Most func() int64
	// ReceiptKeys are the ids of the keys of Vör. See send.Options.
	ReceiptKeys []string

	gather, look, retry time.Duration
}

// Teller tells of the acts of one copy of a service. Several goroutines may use it.
type Teller struct {
	o      Options
	mu     sync.Mutex
	sender *send.Sender
	closed bool
}

// New makes a Teller. It opens nothing yet.
func New(o Options) (*Teller, error) {
	if o.Service == "" || o.Dir == "" || o.Address == "" || o.Credential == nil || o.Install == nil {
		return nil, errors.New("tell: the service, the folder, the address, the credential and the installation are needed")
	}
	if o.Most == nil {
		o.Most = func() int64 { return Most }
	}
	if o.look == 0 {
		o.look = lookEvery
	}
	if o.retry == 0 {
		o.retry = retryEvery
	}
	return &Teller{o: o}, nil
}

// on tells whether the installation has Vör. A record that is missing is an error. One without a list of products is of an
// Odin that is older than Vör.
func (t *Teller) on(ctx context.Context) (bool, error) {
	s, err := t.o.Install.State(ctx)
	if err != nil {
		return false, err
	}
	if s.Version == "" {
		return false, errors.New("tell: there is no record of the installation")
	}
	return len(s.Products) > 0 && s.On(product), nil
}

func (t *Teller) open() (*send.Sender, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil, send.ErrClosed
	}
	if t.sender == nil {
		s, err := send.Open(t.o.Dir, t.o.Address, t.o.Credential, send.Options{Source: t.o.Service, Audience: t.o.Audience,
			ReceiptKeys: t.o.ReceiptKeys, Gather: t.o.gather, Problem: func(error) { failed(context.Background(), "send") }})
		if err != nil {
			return nil, err
		}
		t.sender = s
	}
	return t.sender, nil
}

func failed(ctx context.Context, what logx.Word) {
	logx.Event(ctx, "ledger."+what+"_failed", logx.ErrorKind("vor"))
}

func refused(cause string) error { return errs.New(NotRecorded, map[string]any{"cause": cause}) }

type unsure struct{ error }

func (u unsure) Unwrap() error { return u.error }

// Unsure marks an error of an act of which the service cannot tell whether it was done: the store may have written, and its
// answer was lost. Around then writes no end, because both ok and error would be a guess.
func Unsure(err error) error {
	if err == nil {
		return nil
	}
	return unsure{err}
}

// Around does an act that must be recorded. A record with the outcome running is on the disk before do begins. After it comes
// one with the same SourceID and the outcome ok, or error when do failed. Do may add to the last one what only the act tells,
// such as a new version. Its error is given back as it is. When the first record cannot be written, do is not called and the
// error is NotRecorded.
//
// An error that Unsure marked leaves the record without an end, and comes back without the mark.
//
// Call it where the act is decided, after every check that may refuse it. A program that is killed within do leaves a record
// without an end: nobody knows then from the ledger alone whether the act was done.
func (t *Teller) Around(ctx context.Context, e send.Event, do func(end *send.Event) error) error {
	on, err := t.on(ctx)
	if err != nil {
		return refused(CauseUnknown)
	}
	end := e
	if !on {
		err := do(&end)
		if u := (unsure{}); errors.As(err, &u) {
			return u.error
		}
		return err
	}
	s, err := t.open()
	if err != nil {
		failed(ctx, "open")
		return refused(CauseDisk)
	}
	waiting, err := s.Waiting()
	if err != nil {
		failed(ctx, "append")
		return refused(CauseDisk)
	}
	if waiting >= t.o.Most() {
		return refused(CauseFull)
	}
	if e.SourceID == "" {
		e.SourceID = rand.Text()
	}
	id := e.SourceID
	e.Outcome = "running"
	if err := s.Append(e); err != nil {
		failed(ctx, "append")
		return refused(CauseDisk)
	}
	done := do(&end)
	if u := (unsure{}); errors.As(done, &u) {
		return u.error
	}
	finish := func(of send.Event) error {
		of.SourceID, of.Outcome = id, "ok"
		if done != nil {
			of.Outcome = "error"
		}
		return s.Append(of)
	}
	// What do added may be no part of a record. The end is written without it then.
	if finish(end) != nil && finish(e) != nil {
		failed(ctx, "append")
	}
	return done
}

// After tells of an act that is done. A failure changes nothing of the act and is logged.
func (t *Teller) After(ctx context.Context, events ...send.Event) {
	on, err := t.on(ctx)
	if err != nil {
		failed(ctx, "append")
		return
	}
	if !on {
		return
	}
	s, err := t.open()
	if err != nil {
		failed(ctx, "open")
		return
	}
	if waiting, err := s.Waiting(); err != nil || waiting >= t.o.Most() || s.Append(events...) != nil {
		failed(ctx, "append")
	}
}

// Run enrols this copy of the service when the installation has Vör, and sends what waits until ctx ends. Somebody has to
// approve the sender in Vör. Until then the records wait on the disk.
func (t *Teller) Run(ctx context.Context) {
	for ctx.Err() == nil {
		if on, err := t.on(ctx); err != nil || !on {
			pause(ctx, t.o.look)
			continue
		}
		s, err := t.open()
		if err != nil {
			failed(ctx, "open")
			pause(ctx, t.o.retry)
			continue
		}
		if _, err := s.Enrol(ctx, t.o.Service, "service"); err != nil {
			if ctx.Err() == nil {
				failed(ctx, "enrol")
			}
			pause(ctx, t.o.retry)
			continue
		}
		if s.Run(ctx) != nil {
			failed(ctx, "send")
			pause(ctx, t.o.retry)
		}
	}
}

func pause(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

// Sender is the sender of this copy, or nil as long as nothing was told. Its DeviceID and KeyIDs are what somebody compares
// before they approve it.
func (t *Teller) Sender() *send.Sender {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.sender
}

// Close lets go of the folder. What has no receipt yet stays there.
func (t *Teller) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.closed = true
	if t.sender == nil {
		return nil
	}
	return t.sender.Close()
}
