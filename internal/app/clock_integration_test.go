//go:build integration

package app

import (
	"context"
	"encoding/binary"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/clock"
	timecheck "github.com/iRavenIO/vor/internal/clock"
	ingestion "github.com/iRavenIO/vor/internal/ingest"
	"github.com/iRavenIO/vor/internal/ledger"
)

// timeServer answers on a local port with a clock that is ahead of ours by what ahead says, in seconds.
func timeServer(t *testing.T, ahead *atomic.Int64) net.Addr {
	t.Helper()
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	go func() {
		buf := make([]byte, 512)
		for {
			n, from, err := conn.ReadFrom(buf)
			if err != nil {
				return
			}
			if n < 48 {
				continue
			}
			now := time.Now().Add(time.Duration(ahead.Load()) * time.Second)
			// Seconds since 1900 and a fraction, 32 bits each.
			stamp := uint64(now.Unix()+2208988800)<<32 | uint64(now.Nanosecond())<<32/1e9
			answer := make([]byte, 48)
			answer[0], answer[1] = 4<<3|4, 2
			copy(answer[24:32], buf[40:48])
			binary.BigEndian.PutUint64(answer[32:], stamp)
			binary.BigEndian.PutUint64(answer[40:], stamp)
			_, _ = conn.WriteTo(answer, from)
		}
	}()
	return conn.LocalAddr()
}

// A time server 3 seconds ahead gives an entry off in the real ledger and the alert. Back in line: synced, and the alert ends.
func TestClock_EnteredInTheLedger(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	var ahead atomic.Int64
	at := timeServer(t, &ahead)
	watch := &ingestion.ClockWatch{Chain: c.ledger, Alerts: s.alerts, Clock: clock.System{}, Sources: &timecheck.Checker{
		Sources:   func() []string { return []string{"time.test"} },
		MaxOffset: func() time.Duration { return time.Second },
		Now:       time.Now,
		Dial: func(ctx context.Context, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "udp", at.String())
		},
	}}
	states := func() (out []string) {
		require.NoError(t, s.reader.Blocks(t.Context(), 0, func(b *ledger.Block) error {
			for _, e := range b.Entries {
				if e.Kind == ledger.KindClock {
					require.True(t, e.Known())
					state, _ := e.Value.Get("state").Text()
					sources := e.Value.Get("sources").Items()
					require.Len(t, sources, 1)
					name, _ := sources[0].Get("name").Text()
					require.Equal(t, "time.test", name)
					out = append(out, state)
				}
			}
			return nil
		}))
		return out
	}
	ahead.Store(3)
	watch.Look(t.Context())
	require.Equal(t, []string{"off"}, states())
	require.Contains(t, s.alerts.on, ingestion.ClockOffAlert)
	watch.Look(t.Context())
	require.Equal(t, []string{"off"}, states())

	ahead.Store(0)
	watch.Look(t.Context())
	require.Equal(t, []string{"off", "synced"}, states())
	require.NotContains(t, s.alerts.on, ingestion.ClockOffAlert)
}
