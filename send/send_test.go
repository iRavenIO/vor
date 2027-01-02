package send

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/send/sendtest"
)

func open(t *testing.T, v *sendtest.Vor, dir string, o Options) *Sender {
	t.Helper()
	s, err := Open(dir, v.URL, Token("token"), o)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	v.Lock()
	v.Sender = record.KeysOf(s.signers[0].Public(), s.signers[1].Public())
	v.Unlock()
	return s
}

func names(from, to int) (out []string) {
	for i := from; i <= to; i++ {
		out = append(out, fmt.Sprint("act.", i))
	}
	return out
}

func add(t *testing.T, s *Sender, actions ...string) {
	t.Helper()
	var events []Event
	for _, a := range actions {
		events = append(events, Event{Action: a})
	}
	require.NoError(t, s.Append(events...))
}

func flush(t *testing.T, s *Sender) {
	t.Helper()
	ctx, stop := context.WithTimeout(t.Context(), 20*time.Second)
	defer stop()
	require.NoError(t, s.Flush(ctx))
}

func waits(t *testing.T, s *Sender) int64 {
	t.Helper()
	n, err := s.Waiting()
	require.NoError(t, err)
	return n
}

func TestSend_EachOnceAndWithAReceipt(t *testing.T) {
	t.Parallel()
	v, dir := sendtest.New(t), t.TempDir()
	s := open(t, v, dir, Options{ReceiptKeys: v.IDs()})
	add(t, s, names(1, 3)...)
	require.EqualValues(t, 3, waits(t, s))
	require.Nil(t, s.Receipt())
	flush(t, s)
	require.Zero(t, waits(t, s))
	require.NotEmpty(t, s.Receipt())
	add(t, s, names(4, 5)...)
	device := s.DeviceID()
	require.NoError(t, s.Close())
	require.ErrorIs(t, s.Append(Event{Action: "late"}), ErrClosed)

	// The next program goes on with the same keys and the same stream.
	s = open(t, v, dir, Options{})
	require.Equal(t, device, s.DeviceID())
	require.EqualValues(t, 2, waits(t, s))
	flush(t, s)
	require.Equal(t, names(1, 5), v.Actions())
	require.Len(t, v.Records, 1)

	is, err := os.Stat(filepath.Join(dir, "keys.json"))
	require.NoError(t, err)
	require.EqualValues(t, 0o600, is.Mode().Perm())
	require.NoError(t, s.Close())
	require.NoError(t, os.Chmod(filepath.Join(dir, "keys.json"), 0o640))
	_, err = Open(dir, v.URL, Token("token"), Options{})
	require.ErrorContains(t, err, "0600")
}

func TestSend_OneProgramAtATime(t *testing.T) {
	t.Parallel()
	v, dir := sendtest.New(t), t.TempDir()
	s := open(t, v, dir, Options{})
	_, err := Open(dir, v.URL, Token("token"), Options{})
	require.ErrorIs(t, err, ErrInUse)
	require.NoError(t, s.Close())
	open(t, v, dir, Options{})
}

func TestSend_WhatIsNoRecordIsRefused(t *testing.T) {
	t.Parallel()
	s := open(t, sendtest.New(t), t.TempDir(), Options{Source: "billing"})
	for name, e := range map[string]Event{
		"no action":               {},
		"an action with a space":  {Action: "user signs in"},
		"relayed and no id":       {Action: "a", Trust: record.TrustRelayed, Source: "directory"},
		"relayed and no source":   {Action: "a", Trust: record.TrustRelayed, SourceID: "1"},
		"another outcome":         {Action: "a", Outcome: "fine"},
		"attributes that are big": {Action: "a", Attrs: record.ObjectValue(record.Field("x", record.TextValue(strings.Repeat("x", record.MaxRecord))))},
	} {
		require.ErrorIs(t, s.Append(Event{Action: "before"}, e), record.ErrRefused, name)
	}
	require.Zero(t, waits(t, s), "all or none")
	add(t, s, "fits")
	require.EqualValues(t, 1, waits(t, s))
}

// An answer that got lost: Vör holds the records and the sender does not know it.
func TestSend_ALostAnswer(t *testing.T) {
	t.Parallel()
	v := sendtest.New(t)
	s := open(t, v, t.TempDir(), Options{Problem: func(error) { v.Lock(); v.Lose = false; v.Unlock() }})
	add(t, s, names(1, 3)...)
	v.Lose = true
	flush(t, s)
	require.Equal(t, 2, v.Batches)
	require.Equal(t, names(1, 3), v.Actions())
	require.Zero(t, waits(t, s))
}

func TestSend_VorIsAway(t *testing.T) {
	t.Parallel()
	v := sendtest.New(t)
	var said []error
	s := open(t, v, t.TempDir(), Options{Problem: func(err error) { said = append(said, err) }})
	add(t, s, names(1, 3)...)
	v.Answer = func(w http.ResponseWriter) bool {
		w.Header().Set("Retry-After", "1")
		sendtest.Refuse(w, 503, "store_unavailable", nil)
		return true
	}
	short, stop := context.WithTimeout(t.Context(), 1500*time.Millisecond)
	defer stop()
	err := s.Flush(short)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	var no *Refusal
	require.ErrorAs(t, errors.Join(said...), &no)
	require.Equal(t, "store_unavailable", no.Code)
	require.Equal(t, time.Second, no.After)
	require.EqualValues(t, 3, waits(t, s))
	require.Nil(t, s.Receipt())
	v.Lock()
	v.Answer = nil
	v.Unlock()
	flush(t, s)
	require.Equal(t, names(1, 3), v.Actions())
}

// A yes without a receipt that covers the records is no yes.
func TestSend_AReceiptThatDoesNotHold(t *testing.T) {
	t.Parallel()
	in := func(out map[string]any) map[string]any { return out["receipt"].(map[string]any) }
	for name, c := range map[string]struct {
		keys []string
		bend func(map[string]any)
	}{
		"none":               {nil, func(out map[string]any) { delete(out, "receipt") }},
		"another record":     {nil, func(out map[string]any) { out["held"].(map[string]any)["hash"] = record.HashOf(nil).String() }},
		"fewer records":      {nil, func(out map[string]any) { out["held"].(map[string]any)["seq"] = 2 }},
		"no entry":           {nil, func(out map[string]any) { in(out)["entries"] = []string{} }},
		"an entry of none":   {nil, func(out map[string]any) { in(out)["entry_hashes"] = []string{record.HashOf(nil).String()} }},
		"keys of a stranger": {[]string{record.HashOf(nil).String()}, func(map[string]any) {}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			v := sendtest.New(t)
			v.Bend = c.bend
			ctx, stop := context.WithCancel(t.Context())
			var said error
			s := open(t, v, t.TempDir(), Options{ReceiptKeys: c.keys, Problem: func(err error) { said = err; stop() }})
			add(t, s, names(1, 3)...)
			require.Error(t, s.Flush(ctx))
			require.ErrorIs(t, said, ErrReceipt)
			require.EqualValues(t, 3, waits(t, s))
			require.Nil(t, s.Receipt())
		})
	}
}

// What a fall of the machine left of a record goes, and what was written before it stays.
func TestOpen_ARecordThatWasNotWrittenToItsEnd(t *testing.T) {
	t.Parallel()
	v, dir := sendtest.New(t), t.TempDir()
	s := open(t, v, dir, Options{})
	add(t, s, names(1, 3)...)
	require.NoError(t, s.Close())
	path := s.log.path(s.log.parts[0])
	whole, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, whole[:len(whole)-5], 0o600))
	s = open(t, v, dir, Options{})
	require.EqualValues(t, 2, waits(t, s))
	add(t, s, "act.3")
	flush(t, s)
	require.Equal(t, names(1, 3), v.Actions())

	// Only the first record of a part, and cut: the part goes.
	require.NoError(t, s.Close())
	other := s.log.path(&part{stream: s.log.head.Stream, first: 4})
	require.NoError(t, os.WriteFile(other, []byte(`{"action"`), 0o600))
	s = open(t, v, dir, Options{})
	require.EqualValues(t, 3, s.log.head.Seq)
	require.NoFileExists(t, other)
}

func TestOpen_ADamagedLog(t *testing.T) {
	t.Parallel()
	v, dir := sendtest.New(t), t.TempDir()
	s := open(t, v, dir, Options{})
	add(t, s, names(1, 3)...)
	require.NoError(t, s.Close())
	path := s.log.path(s.log.parts[0])
	whole, err := os.ReadFile(path)
	require.NoError(t, err)
	again := func() error { _, err := Open(dir, v.URL, Token("token"), Options{}); return err }
	require.NoError(t, os.WriteFile(path, []byte(strings.Replace(string(whole), "act.2", "act.9", 1)), 0o600))
	require.ErrorIs(t, again(), ErrDamaged)
	require.NoError(t, os.WriteFile(path, whole, 0o600))
	require.NoError(t, os.Rename(filepath.Join(dir, "keys.json"), filepath.Join(dir, "away")))
	require.ErrorIs(t, again(), ErrDamaged, "no new keys for old records")
	require.NoError(t, os.Rename(filepath.Join(dir, "away"), filepath.Join(dir, "keys.json")))

	s = open(t, v, dir, Options{})
	flush(t, s)
	require.NoError(t, s.Close())
	first := strings.SplitAfter(string(whole), "\n")[0]
	require.NoError(t, os.WriteFile(path, []byte(first), 0o600))
	require.ErrorIs(t, again(), ErrDamaged, "the log ends before what is held")
}

// A folder that came back from an older copy has a second history. It is never told that Vör holds it, and what comes later
// is held all the same.
func TestSend_AFolderFromAnOlderCopy(t *testing.T) {
	t.Parallel()
	v, dir, older := sendtest.New(t), t.TempDir(), t.TempDir()
	s := open(t, v, dir, Options{})
	add(t, s, names(1, 3)...)
	flush(t, s)
	require.NoError(t, s.Close())
	require.NoError(t, os.RemoveAll(older))
	require.NoError(t, os.CopyFS(older, os.DirFS(dir)))
	require.NoError(t, os.Chmod(filepath.Join(older, "keys.json"), 0o600))
	s = open(t, v, dir, Options{})
	add(t, s, "act.4")
	flush(t, s)
	require.NoError(t, s.Close())

	var said []error
	s = open(t, v, older, Options{Problem: func(err error) { said = append(said, err) }})
	stream := s.log.head.Stream
	add(t, s, "other.4")
	flush(t, s)
	require.Len(t, said, 1)
	require.Equal(t, map[string]Stopped{stream: {Code: "stream_fork", From: 4}}, s.Stopped())
	require.Zero(t, waits(t, s))
	add(t, s, "later")
	flush(t, s)
	require.Equal(t, append(names(1, 4), "stream.continued", "later"), v.Actions())
	require.NoError(t, s.Close())
	s = open(t, v, older, Options{})
	require.Len(t, s.Stopped(), 1)
	add(t, s, "latest")
	flush(t, s)
	require.Equal(t, append(names(1, 4), "stream.continued", "later", "latest"), v.Actions())
}

// Vör lost its newest part, and its owner accepted that. The sender sends it again, by itself or when Vör names the gap.
func TestSend_VorLostItsNewestPart(t *testing.T) {
	t.Parallel()
	for _, idle := range []bool{false, true} {
		v := sendtest.New(t)
		s := open(t, v, t.TempDir(), Options{})
		add(t, s, names(1, 2)...)
		flush(t, s)
		first := s.log.head.Stream
		s.mu.Lock()
		s.log.head.Seq += perStream // the next record begins a stream
		s.mu.Unlock()
		add(t, s, names(3, 5)...)
		flush(t, s)
		want := append(append(names(1, 2), "stream.continued"), names(3, 5)...)
		require.Equal(t, want, v.Actions())
		v.Lock()
		v.Records[first] = v.Records[first][:1]
		delete(v.Records, s.log.head.Stream)
		v.Unlock()
		if idle {
			s.looked = time.Time{}
		} else {
			add(t, s, "act.6")
			want = append(want, "act.6")
		}
		flush(t, s)
		require.Equal(t, want, v.Actions(), idle)
		require.Zero(t, waits(t, s))
	}
}

func TestSend_ABatchThatIsTooLarge(t *testing.T) {
	t.Parallel()
	v := sendtest.New(t)
	v.Most = 3
	s := open(t, v, t.TempDir(), Options{})
	add(t, s, names(1, 8)...)
	flush(t, s)
	require.Equal(t, names(1, 8), v.Actions())
}

func TestDisk_PartsGoWhenTheyAreHeldAndOld(t *testing.T) {
	t.Parallel()
	v, dir := sendtest.New(t), t.TempDir()
	s := open(t, v, dir, Options{Keep: time.Hour})
	big := record.ObjectValue(record.Field("x", record.TextValue(strings.Repeat("x", 30_000))))
	for range 3 {
		var events []Event
		for range 150 {
			events = append(events, Event{Action: "big", Attrs: big})
		}
		require.NoError(t, s.Append(events...))
	}
	require.Len(t, s.log.parts, 3)
	require.NoError(t, s.Close())
	s = open(t, v, dir, Options{Keep: time.Hour})
	require.EqualValues(t, 450, waits(t, s))
	flush(t, s)
	require.Len(t, v.Actions(), 450)
	require.Len(t, s.log.parts, 3, "they are young")
	old := time.Now().Add(-2 * time.Hour)
	for _, p := range s.log.parts {
		require.NoError(t, os.Chtimes(s.log.path(p), old, old))
	}
	add(t, s, "small")
	flush(t, s)
	require.Len(t, s.log.parts, 1)
	require.NoError(t, s.Close())
	s = open(t, v, dir, Options{})
	add(t, s, "smaller")
	flush(t, s)
	require.Len(t, v.Actions(), 452)
}

func TestNewStream_SortsBehindTheOneBefore(t *testing.T) {
	t.Parallel()
	now := time.Now()
	one := newStream(now, "")
	two := newStream(now.Add(-time.Hour), one)
	require.True(t, record.IsRunID(one) && record.IsRunID(two), one+two)
	require.Less(t, one, two)
}
