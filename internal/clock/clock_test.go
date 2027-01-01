package clock

import (
	"bytes"
	"context"
	"encoding/binary"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// server is a time server on a local port. Its clock is ahead of ours by what ahead says.
type server struct {
	conn  net.PacketConn
	ahead atomic.Int64 // nanoseconds
	// how is what it does with a request: "" answers, "garbage" answers bytes that are no time, "silent" answers nothing,
	// "stale" answers with another stamp than that of the request.
	how atomic.Value
}

func newServer(t testing.TB) *server {
	t.Helper()
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	s := &server{conn: conn}
	s.how.Store("")
	t.Cleanup(func() { _ = conn.Close() })
	go func() {
		buf := make([]byte, 512)
		for {
			n, from, err := conn.ReadFrom(buf)
			if err != nil {
				return
			}
			if n < packetSize {
				continue
			}
			now := stampOf(time.Now().Add(time.Duration(s.ahead.Load())))
			answer := make([]byte, packetSize)
			answer[0], answer[1] = 4<<3|4, 2
			copy(answer[24:32], buf[40:48])
			binary.BigEndian.PutUint64(answer[32:], uint64(now))
			binary.BigEndian.PutUint64(answer[40:], uint64(now))
			switch s.how.Load().(string) {
			case "silent":
				continue
			case "garbage":
				answer = bytes.Repeat([]byte{0xff}, 60)
			case "stale":
				answer[24]++
			}
			_, _ = conn.WriteTo(answer, from)
		}
	}()
	return s
}

// dialTo sends each name to its server.
func dialTo(servers map[string]*server) Dial {
	return func(ctx context.Context, name string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "udp", servers[name].conn.LocalAddr().String())
	}
}

func checker(servers map[string]*server, names ...string) *Checker {
	return &Checker{Sources: func() []string { return names }, MaxOffset: func() time.Duration { return time.Second }, Now: time.Now,
		Dial: dialTo(servers)}
}

func TestMeasure(t *testing.T) {
	a, b, c := newServer(t), newServer(t), newServer(t)
	servers := map[string]*server{"a.test": a, "b.test": b, "c.test": c}
	near := func(want, got time.Duration) {
		t.Helper()
		require.InDelta(t, float64(want), float64(got), float64(500*time.Millisecond))
	}

	r := checker(servers).Measure(t.Context())
	require.Equal(t, Reading{State: Unknown}, r, "no source is set")

	r = checker(servers, "a.test").Measure(t.Context())
	require.Equal(t, Synced, r.State)
	require.Len(t, r.Sources, 1)
	require.Equal(t, "a.test", r.Sources[0].Name)
	near(0, r.Offset)

	// The source is 3 seconds ahead.
	a.ahead.Store(int64(3 * time.Second))
	r = checker(servers, "a.test").Measure(t.Context())
	require.Equal(t, Off, r.State)
	near(3*time.Second, r.Offset)
	near(3*time.Second, r.Sources[0].Offset)
	a.ahead.Store(int64(-3 * time.Second))
	r = checker(servers, "a.test").Measure(t.Context())
	require.Equal(t, Off, r.State)
	near(-3*time.Second, r.Offset)

	// One of three is far off: the middle one counts.
	r = checker(servers, "a.test", "b.test", "c.test").Measure(t.Context())
	require.Equal(t, Synced, r.State)
	require.Len(t, r.Sources, 3)
	near(0, r.Offset)
	// Two of two disagree: the lower one, never a mean.
	r = checker(servers, "a.test", "b.test").Measure(t.Context())
	require.Equal(t, Off, r.State)
	near(-3*time.Second, r.Offset)

	// A name twice, a name that is no host, and more than four.
	r = checker(servers, "b.test", "b.test", "B.test", "b test", "../x", "").Measure(t.Context())
	require.Equal(t, 1, r.Set)
	require.Len(t, r.Sources, 1)
	servers["d.test"], servers["e.test"] = b, b
	r = checker(servers, "a.test", "b.test", "c.test", "d.test", "e.test").Measure(t.Context())
	require.Equal(t, MaxSources, r.Set)
}

// A source that answers what is no time, answers to something else or never answers is left out.
func TestMeasure_ASourceThatIsNoSource(t *testing.T) {
	bad, good := newServer(t), newServer(t)
	servers := map[string]*server{"bad.test": bad, "good.test": good}
	for _, how := range []string{"garbage", "stale", "silent"} {
		bad.how.Store(how)
		r := checker(servers, "bad.test").Measure(t.Context())
		require.Equal(t, Reading{State: Unknown, Set: 1}, r, how)
		r = checker(servers, "bad.test", "good.test").Measure(t.Context())
		require.Equal(t, Synced, r.State, how)
		require.Len(t, r.Sources, 1, how)
		require.Equal(t, "good.test", r.Sources[0].Name, how)
	}
	// A name that leads nowhere.
	c := checker(servers, "good.test")
	c.Dial = func(context.Context, string) (net.Conn, error) { return nil, net.UnknownNetworkError("none") }
	require.Equal(t, Reading{State: Unknown, Set: 1}, c.Measure(t.Context()))
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	require.Equal(t, Unknown, checker(servers, "good.test").Measure(ended).State)
}

func TestOffsetOf(t *testing.T) {
	left := time.Unix(1_800_000_000, 0)
	back := left.Add(100 * time.Millisecond)
	sent := stampOf(left)
	answer := func(change func(b []byte)) []byte {
		b := make([]byte, packetSize)
		b[0], b[1] = 4<<3|4, 1
		binary.BigEndian.PutUint64(b[24:], uint64(sent))
		at := stampOf(left.Add(5*time.Second + 50*time.Millisecond))
		binary.BigEndian.PutUint64(b[32:], uint64(at))
		binary.BigEndian.PutUint64(b[40:], uint64(at))
		if change != nil {
			change(b)
		}
		return b
	}
	offset, err := offsetOf(answer(nil), sent, left, back)
	require.NoError(t, err)
	require.InDelta(t, float64(5*time.Second), float64(offset), float64(time.Millisecond))
	require.WithinDuration(t, left, stampOf(left).time(), time.Microsecond)
	// The era after 2036.
	later := time.Date(2040, 1, 1, 0, 0, 0, 0, time.UTC)
	require.WithinDuration(t, later, stampOf(later).time(), time.Microsecond)

	for name, change := range map[string]func(b []byte){
		"the mode of a client":       func(b []byte) { b[0] = 4<<3 | 3 },
		"version 2":                  func(b []byte) { b[0] = 2<<3 | 4 },
		"a clock that is not set":    func(b []byte) { b[0] |= 3 << 6 },
		"a word of refusal":          func(b []byte) { b[1] = 0 },
		"stratum 16":                 func(b []byte) { b[1] = 16 },
		"the stamp of another":       func(b []byte) { b[31]++ },
		"no time of receipt":         func(b []byte) { clear(b[32:40]) },
		"no time of the answer":      func(b []byte) { clear(b[40:48]) },
		"an answer before the query": func(b []byte) { binary.BigEndian.PutUint64(b[40:], uint64(stampOf(left))) },
	} {
		_, err := offsetOf(answer(change), sent, left, back)
		require.ErrorIs(t, err, ErrAnswer, name)
	}
	_, err = offsetOf(answer(nil)[:47], sent, left, back)
	require.ErrorIs(t, err, ErrAnswer)
	_, err = offsetOf(answer(nil), sent, back, left)
	require.ErrorIs(t, err, ErrAnswer, "our clock went back meanwhile")
	require.Equal(t, byte(4<<3|3), request(sent)[0])
	require.Len(t, request(sent), packetSize)
}

func TestIsHost(t *testing.T) {
	for _, name := range []string{"time.example.org", "a.b", "ntp-1.example", "0.pool.ntp.org", "127.0.0.1", "chrony.kube-system.svc"} {
		require.True(t, IsHost(name), name)
	}
	for _, name := range []string{"", "a", "anna", "localhost", "Time.example.org", "a b", "-a.test", "a-.test", "a..b", "a.test.", "a/b", "a:123", "ä.test",
		string(bytes.Repeat([]byte("a."), 127)) + "a"} {
		require.False(t, IsHost(name), name)
	}
}

func FuzzOffsetOf(f *testing.F) {
	left := time.Unix(1_800_000_000, 0)
	f.Add(request(stampOf(left)))
	f.Add(bytes.Repeat([]byte{0xff}, 60))
	f.Fuzz(func(t *testing.T, answer []byte) {
		offset, err := offsetOf(answer, stampOf(left), left, left.Add(time.Second))
		if err != nil && offset != 0 {
			t.Fatal("an offset beside an error")
		}
	})
}
