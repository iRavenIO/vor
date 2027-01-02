//go:build integration

package app

import (
	"context"
	"crypto/x509"
	"encoding/base64"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/stamp"
	"github.com/iRavenIO/vor/internal/stamp/stamptest"
	"github.com/iRavenIO/vor/internal/store"
)

// A time stamp of an authority, here one of the test, over the real ledger: the entry names the block before it, and the
// token in it holds against the chain.
func TestStamps_OverTheRealLedger(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	objects := s.emptied(t)
	p := s.inside(t)
	keys, err := p.openKeys(t.Context())
	require.NoError(t, err)
	alerts := &alerted{on: map[string]any{}}
	reader := ledger.Reader{Objects: objects, Keys: p.epochKeys}
	ctx, stop := context.WithCancel(context.Background())
	var running sync.WaitGroup
	t.Cleanup(func() { stop(); running.Wait() })
	l := ledger.New(ledger.Options{Reader: reader, Marks: &store.Marks{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}},
		Alerts: alerts, Queue: s.stack.Queue(), Clock: clock.System{}, Epoch: keys.epoch, Signers: keys.signers, Tenant: s.stack.Tenant,
		Origin: "https://vor.test", Gather: func() time.Duration { return 20 * time.Millisecond }})
	running.Go(func() { l.Run(ctx) })
	require.NoError(t, l.Follow(ctx))

	a := stamptest.New(t, stamptest.RSA, time.Now)
	address, transport := a.Serve(t)
	every := time.Hour
	watch := p.stamping(l, reader)
	watch.Alerts = alerts
	watch.Address = func() string { return address }
	watch.Certs = func() []string { return []string{stamptest.PEM(a.Root)} }
	watch.Every = func() time.Duration { return every }
	watch.Ask = func(ctx context.Context, address string, hash []byte) ([]byte, *big.Int, error) {
		return stamp.Ask(ctx, transport, address, hash)
	}
	// stamps reads the ledger: each block follows the one before it, and each time stamp is held against its block.
	stamps := func() (over []int64) {
		hashes := map[int64]string{}
		require.NoError(t, reader.Blocks(t.Context(), 0, func(b *ledger.Block) error {
			hashes[b.N] = b.Hash.String()
			for _, e := range b.Entries {
				if e.Kind != ledger.KindTimestamp {
					continue
				}
				require.True(t, e.Known())
				n, _ := e.Value.Get("n").Whole()
				require.Less(t, n, b.N, "over a block before its own")
				hash, _ := e.Value.Get("hash").Text()
				require.Equal(t, hashes[n], hash)
				text, _ := e.Value.Get("token").Text()
				token, err := base64.StdEncoding.DecodeString(text)
				require.NoError(t, err)
				is, err := stamp.Parse(token)
				require.NoError(t, err)
				want, ok := record.ParseHash(hash)
				require.True(t, ok)
				_, err = is.Verify(stamp.Check{Imprint: want[:], Chain: []*x509.Certificate{a.Root}, Now: time.Now(), Within: 5 * time.Minute})
				require.NoError(t, err)
				over = append(over, n)
			}
			return nil
		}))
		return over
	}

	// A block to stamp: what the clock is worth, as ingest writes it at its start.
	_, err = l.Append(ctx, record.ObjectValue(record.Field("kind", record.TextValue(ledger.KindClock)),
		record.Field("state", record.TextValue("unknown")), record.Field("sources", record.ArrayValue())))
	require.NoError(t, err)
	watch.Look(ctx)
	first := stamps()
	require.Len(t, first, 1)
	// Not again within the hour. With no time between stamps, the next one is over the block of the first.
	watch.Look(ctx)
	require.Equal(t, first, stamps())
	every = 0
	watch.Look(ctx)
	second := stamps()
	require.Len(t, second, 2)
	require.Greater(t, second[1], second[0])
	require.Equal(t, 2, a.Asked)

	// A token over another hash is not entered, and after three of them somebody is told.
	a.Change = func(is *stamptest.Answer) { is.Imprint = make([]byte, 48) }
	for range 3 {
		require.NotContains(t, alerts.on, "vor.timestamp.failed")
		watch.Look(ctx)
	}
	require.Contains(t, alerts.on, "vor.timestamp.failed")
	require.Equal(t, second, stamps())
	a.Change = nil
	watch.Look(ctx)
	require.Len(t, stamps(), 3)
	require.NotContains(t, alerts.on, "vor.timestamp.failed")
}
