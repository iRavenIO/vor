package tell

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/install"
	"github.com/iRavenIO/vor/send"
	"github.com/iRavenIO/vor/send/sendtest"
)

// installed is the record of the installation.
type installed struct{ state atomic.Pointer[install.State] }

func (i *installed) State(context.Context) (install.State, error) {
	if s := i.state.Load(); s != nil {
		return *s, nil
	}
	return install.State{}, errors.New("the cache does not answer")
}

func (i *installed) has(products ...string) *installed {
	i.state.Store(&install.State{Form: install.Form, State: install.Installed, Version: "0.9.0", Products: products})
	return i
}

func withVor() *installed { return new(installed).has("heimdall", "odin", "vor") }

func teller(t *testing.T, address, dir string, i *installed, most int64) *Teller {
	t.Helper()
	x, err := New(Options{Service: "billing", Dir: dir, Address: address, Credential: send.Token(sendtest.Token), Install: i,
		Most: func() int64 { return most }, gather: time.Millisecond, look: 5 * time.Millisecond, retry: 5 * time.Millisecond})
	require.NoError(t, err)
	t.Cleanup(func() { _ = x.Close() })
	return x
}

// run runs the teller until the function that it gives is called.
func run(t *testing.T, x *Teller) (stop func()) {
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); x.Run(ctx) }()
	stop = func() { cancel(); <-done }
	t.Cleanup(stop)
	return stop
}

type told struct{ action, outcome, id, source, version string }

// held gives what Vör holds, in order.
func held(t *testing.T, v *sendtest.Vor) (out []told) {
	t.Helper()
	v.Lock()
	defer v.Unlock()
	for _, lines := range v.Records {
		for _, line := range lines {
			r, err := record.Read(line)
			require.NoError(t, err)
			text := func(v record.Value) string { s, _ := v.Text(); return s }
			out = append(out, told{text(r.Get("action")), text(r.Get("outcome")), text(r.Get("source_id")), text(r.Get("source")), text(r.Get("attrs").Get("version"))})
		}
	}
	return out
}

func arrive(t *testing.T, v *sendtest.Vor, n int) []told {
	t.Helper()
	require.Eventually(t, func() bool { return len(held(t, v)) >= n }, 30*time.Second, 10*time.Millisecond)
	return held(t, v)
}

func cause(t *testing.T, err error) any {
	t.Helper()
	var e *errs.Error
	require.ErrorAs(t, err, &e)
	require.Equal(t, NotRecorded, e.Code)
	require.Equal(t, 503, e.Status)
	return e.Details["cause"]
}

var saved = send.Event{Action: "policy.saved", Targets: []record.Target{{Type: "policy", ID: "pol_1"}}}

func TestAround_ARecordBeforeAndAfter(t *testing.T) {
	v := sendtest.New(t)
	x := teller(t, v.URL, t.TempDir(), withVor(), 100)
	require.NoError(t, x.Around(t.Context(), saved, func(end *send.Event) error {
		n, err := x.Sender().Waiting()
		require.NoError(t, err)
		require.EqualValues(t, 1, n, "the first record is on the disk before the act")
		end.Attrs = record.ObjectValue(record.Field("version", record.TextValue("7")))
		return nil
	}))
	no := errors.New("the store is away")
	require.Equal(t, no, x.Around(t.Context(), saved, func(*send.Event) error { return no }))
	x.After(t.Context(), send.Event{Action: "alert.raised"})
	run(t, x)

	got := arrive(t, v, 5)
	require.Len(t, got, 5)
	one, two := got[0].id, got[2].id
	require.NotEmpty(t, one)
	require.NotEqual(t, one, two)
	require.Equal(t, []told{{"policy.saved", "running", one, "billing", ""}, {"policy.saved", "ok", one, "billing", "7"},
		{"policy.saved", "running", two, "billing", ""}, {"policy.saved", "error", two, "billing", ""},
		{"alert.raised", "ok", "", "billing", ""}}, got)
}

// Of an act whose end nobody knows the ledger claims nothing.
func TestAround_Unsure(t *testing.T) {
	require.NoError(t, Unsure(nil))
	v := sendtest.New(t)
	lost := errors.New("the answer was lost")
	act := func(*send.Event) error { return Unsure(lost) }
	require.Equal(t, lost, teller(t, v.URL, t.TempDir(), new(installed).has("odin"), 100).Around(t.Context(), saved, act))
	x := teller(t, v.URL, t.TempDir(), withVor(), 100)
	require.Equal(t, lost, x.Around(t.Context(), saved, act))
	x.After(t.Context(), send.Event{Action: "alert.raised"})
	run(t, x)
	got := arrive(t, v, 2)
	require.Equal(t, []string{"running", "alert.raised"}, []string{got[0].outcome, got[1].action})
}

// What the act adds may be no part of a record. The end is there all the same.
func TestAround_AnEndThatIsNoRecord(t *testing.T) {
	v := sendtest.New(t)
	x := teller(t, v.URL, t.TempDir(), withVor(), 100)
	require.NoError(t, x.Around(t.Context(), saved, func(end *send.Event) error { end.Action = "Not A Name"; return nil }))
	require.ErrorContains(t, x.Around(t.Context(), send.Event{Action: "Not A Name"}, func(*send.Event) error { panic("done") }), NotRecorded)
	run(t, x)
	got := arrive(t, v, 2)
	require.Equal(t, []string{"running", "ok"}, []string{got[0].outcome, got[1].outcome})
}

func TestTeller_OffAndUnknown(t *testing.T) {
	v := sendtest.New(t)
	dir := filepath.Join(t.TempDir(), "vor")
	i := new(installed).has("heimdall", "odin")
	x := teller(t, v.URL, dir, i, 100)
	stop := run(t, x)
	done := 0
	act := func(*send.Event) error { done++; return nil }
	require.NoError(t, x.Around(t.Context(), saved, act))
	x.After(t.Context(), saved)
	i.has()
	require.NoError(t, x.Around(t.Context(), saved, act), "an Odin that is older than Vör")
	require.Equal(t, 2, done)

	// Unknown is never off.
	i.state.Store(nil)
	require.Equal(t, CauseUnknown, cause(t, x.Around(t.Context(), saved, act)))
	i.state.Store(&install.State{Form: install.Form, State: install.Fresh})
	require.Equal(t, CauseUnknown, cause(t, x.Around(t.Context(), saved, act)))
	x.After(t.Context(), saved)
	require.Equal(t, 2, done)
	require.Nil(t, x.Sender())
	require.NoDirExists(t, dir)

	// It is switched on while the program runs.
	i.has("vor")
	require.NoError(t, x.Around(t.Context(), saved, act))
	require.Len(t, arrive(t, v, 2), 2)
	stop()
}

func TestTeller_BeyondTheBound(t *testing.T) {
	v := sendtest.New(t)
	v.Away(true)
	x := teller(t, v.URL, t.TempDir(), withVor(), 4)
	run(t, x)
	done := 0
	act := func(*send.Event) error { done++; return nil }
	for range 2 {
		require.NoError(t, x.Around(t.Context(), saved, act))
	}
	require.Equal(t, CauseFull, cause(t, x.Around(t.Context(), saved, act)))
	x.After(t.Context(), saved)
	require.Equal(t, 2, done)
	v.Away(false)
	require.Len(t, arrive(t, v, 4), 4)
	require.Eventually(t, func() bool { return x.Around(t.Context(), saved, act) == nil }, 10*time.Second, 10*time.Millisecond)
	require.Equal(t, 3, done)
}

func TestTeller_TheFolderCannotBeWritten(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(file, nil, 0o600))
	x := teller(t, "http://127.0.0.1:1", filepath.Join(file, "vor"), withVor(), 4)
	require.Equal(t, CauseDisk, cause(t, x.Around(t.Context(), saved, func(*send.Event) error { panic("done") })))
	x.After(t.Context(), saved)
}

func TestNew_WhatIsMissing(t *testing.T) {
	_, err := New(Options{Service: "billing"})
	require.Error(t, err)
}

const killed = "TELL_TEST_KILLED"

// A program is killed again and again while it acts. Each act that it said was done is held once with both records, and no
// record is there twice.
func TestTeller_KilledInTheMiddle(t *testing.T) {
	if at := os.Getenv(killed); at != "" {
		address, dir, _ := strings.Cut(at, " ")
		x := teller(t, address, dir, withVor(), 100_000)
		run(t, x)
		for {
			id := fmt.Sprintf("%d.%d", os.Getpid(), time.Now().UnixNano())
			e := saved
			e.SourceID = id
			require.NoError(t, x.Around(t.Context(), e, func(*send.Event) error { return nil }))
			fmt.Println("done " + id)
		}
	}
	v, dir := sendtest.New(t), t.TempDir()
	var done []string
	for round := 0; round < 4 || len(done) < 500; round++ {
		c := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestTeller_KilledInTheMiddle$")
		c.Env = append(os.Environ(), killed+"="+v.URL+" "+dir)
		out, err := c.StdoutPipe()
		require.NoError(t, err)
		require.NoError(t, c.Start())
		n := 0
		for lines := bufio.NewScanner(out); lines.Scan(); {
			if id, ok := strings.CutPrefix(lines.Text(), "done "); ok {
				done = append(done, id)
				if n++; n == 125+round {
					require.NoError(t, c.Process.Kill())
				}
			}
		}
		require.Error(t, c.Wait())
	}
	x := teller(t, v.URL, dir, withVor(), 100_000)
	run(t, x)
	require.NoError(t, x.Around(t.Context(), send.Event{Action: "last.one"}, func(*send.Event) error { return nil }))
	seen := map[string][]string{}
	require.Eventually(t, func() bool {
		clear(seen)
		for _, one := range held(t, v) {
			seen[one.id] = append(seen[one.id], one.outcome)
			if one.action == "last.one" && one.outcome == "ok" {
				return true
			}
		}
		return false
	}, 30*time.Second, 50*time.Millisecond)
	require.GreaterOrEqual(t, len(done)*2, 1000)
	for _, id := range done {
		require.Equal(t, []string{"running", "ok"}, seen[id])
		delete(seen, id)
	}
	for id, outcomes := range seen {
		require.True(t, slices.Equal(outcomes, []string{"running"}) || slices.Equal(outcomes, []string{"running", "ok"}), "%s: %v", id, outcomes)
	}
	v.Lock()
	defer v.Unlock()
	require.Len(t, v.Records, 1, "one stream without a gap")
}
