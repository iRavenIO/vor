package ingest

import (
	"context"
	"crypto/sha512"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/stamp"
	"github.com/iRavenIO/vor/internal/stamp/stamptest"
)

// stampChain is a ledger in memory: each append is a block, and each block has a hash of its own.
type stampChain struct {
	now    func() time.Time
	blocks []*ledger.Block
	down   bool
}

func (c *stampChain) Append(_ context.Context, values ...record.Value) (*ledger.Receipt, error) {
	if c.down {
		return nil, ledger.ErrDropped
	}
	b := &ledger.Block{Header: ledger.Header{N: int64(len(c.blocks) + 1), Epoch: 3, At: c.now().UnixMicro()}}
	b.Hash = record.HashOf(fmt.Appendf(nil, "block %d", b.N))
	for _, v := range values {
		entry, err := ledger.NewEntry(v)
		if err != nil || !entry.Known() {
			return nil, ledger.ErrRefused
		}
		b.Entries = append(b.Entries, entry)
	}
	c.blocks = append(c.blocks, b)
	return &ledger.Receipt{Block: b.N}, nil
}

func (c *stampChain) Blocks(_ context.Context, n int64, each func(b *ledger.Block) error) error {
	if c.down {
		return ledger.ErrBehind
	}
	for _, b := range c.blocks[n:] {
		if err := each(b); err != nil {
			return err
		}
	}
	return nil
}

// stamps gives the time stamp entries, each with the number of its block.
func (c *stampChain) stamps() (out []record.Value, in []int64) {
	for _, b := range c.blocks {
		for _, e := range b.Entries {
			if e.Kind == ledger.KindTimestamp {
				out, in = append(out, e.Value), append(in, b.N)
			}
		}
	}
	return out, in
}

type stamping struct {
	w       *world
	chain   *stampChain
	a       *stamptest.Authority
	address string
	certs   []string
	every   time.Duration
	ask     func(ctx context.Context, address string, hash []byte) ([]byte, *big.Int, error)
}

func newStamping(t *testing.T) *stamping {
	w := newWorld(t)
	s := &stamping{w: w, chain: &stampChain{now: w.clock.Now}, a: stamptest.New(t, stamptest.ECDSA, w.clock.Now), every: time.Hour}
	address, transport := s.a.Serve(t)
	s.address, s.certs = address, []string{stamptest.PEM(s.a.Root)}
	s.ask = func(ctx context.Context, address string, hash []byte) ([]byte, *big.Int, error) {
		return stamp.Ask(ctx, transport, address, hash)
	}
	_, err := s.chain.Append(t.Context(), record.ObjectValue(text("kind", ledger.KindClock), text("state", "unknown"),
		record.Field("sources", record.ArrayValue())))
	require.NoError(t, err)
	return s
}

func (s *stamping) watch() *StampWatch {
	return &StampWatch{Chain: s.chain, Blocks: s.chain, Alerts: s.w.told, Clock: s.w.clock, Address: func() string { return s.address },
		Certs: func() []string { return s.certs }, Every: func() time.Duration { return s.every },
		Ask: func(ctx context.Context, address string, hash []byte) ([]byte, *big.Int, error) {
			return s.ask(ctx, address, hash)
		}}
}

func (s *stamping) alerts() map[string]map[string]any {
	s.w.told.mu.Lock()
	defer s.w.told.mu.Unlock()
	out := map[string]map[string]any{}
	for key, data := range s.w.told.on {
		if strings.HasPrefix(key, "vor.timestamp.") {
			out[key] = data
		}
	}
	return out
}

func TestStampWatch_AStampAnHourEachOverTheBlockBefore(t *testing.T) {
	s := newStamping(t)
	watch := s.watch()
	ctx := t.Context()

	// Off until the owner names an authority.
	address := s.address
	s.address = ""
	watch.Look(ctx)
	require.Zero(t, s.a.Asked)
	s.address = address

	watch.Look(ctx)
	entries, in := s.chain.stamps()
	require.Len(t, entries, 1)
	require.Equal(t, []int64{2}, in)
	first := entries[0]
	member := func(v record.Value, name string) string { text, _ := v.Get(name).Text(); return text }
	n, _ := first.Get("n").Whole()
	epoch, _ := first.Get("epoch").Whole()
	require.EqualValues(t, 1, n)
	require.EqualValues(t, 3, epoch)
	require.Equal(t, s.chain.blocks[0].Hash.String(), member(first, "hash"))
	require.Equal(t, "rfc3161", member(first, "form"))
	by := sha512.Sum384(s.a.Cert.Raw)
	require.Equal(t, "sha384:"+hex.EncodeToString(by[:]), member(first, "tsa"))
	require.Len(t, first.Members(), 7)
	// The token in the ledger is one that anybody can check against the chain: over the 48 bytes that block 2 holds as
	// prev, at the time of the authority.
	token, err := base64.StdEncoding.DecodeString(member(first, "token"))
	require.NoError(t, err)
	is, err := stamp.Parse(token)
	require.NoError(t, err)
	hash := s.chain.blocks[0].Hash
	_, err = is.Verify(stamp.Check{Imprint: hash[:], Chain: []*x509.Certificate{s.a.Root}, Now: s.w.clock.Now(), Within: time.Minute})
	require.NoError(t, err)

	// Not again within the hour, whatever else is written.
	for range 59 {
		s.w.clock.Add(time.Minute)
		watch.Look(ctx)
	}
	require.Equal(t, 1, s.a.Asked)
	// Then one an hour, each over the newest block: here the block that holds the stamp before it.
	for hour := 2; hour <= 4; hour++ {
		s.w.clock.Add(time.Minute)
		watch.Look(ctx)
		entries, in = s.chain.stamps()
		require.Len(t, entries, hour)
		n, _ = entries[hour-1].Get("n").Whole()
		require.EqualValues(t, in[hour-2], n)
		require.Equal(t, s.chain.blocks[n-1].Hash.String(), member(entries[hour-1], "hash"))
		s.w.clock.Add(59 * time.Minute)
		watch.Look(ctx)
	}
	require.Equal(t, 4, s.a.Asked)
	require.Empty(t, s.alerts())

	// Another copy reads the stamps of this one in the ledger, and writes none before an hour is over.
	other := s.watch()
	other.Look(ctx)
	require.Equal(t, 4, s.a.Asked)
	// A copy that starts later does the same.
	s.w.clock.Add(time.Minute)
	other.Look(ctx)
	watch.Look(ctx)
	require.Equal(t, 5, s.a.Asked)
	// With a shorter time between stamps the next one is due sooner.
	s.every = 5 * time.Minute
	s.w.clock.Add(5 * time.Minute)
	watch.Look(ctx)
	require.Equal(t, 6, s.a.Asked)
}

func TestStampWatch_ATokenThatFailsACheckIsNotEntered(t *testing.T) {
	s := newStamping(t)
	watch := s.watch()
	ctx := t.Context()
	other := stamptest.New(t, stamptest.ECDSA, s.w.clock.Now)
	noStamps := stamptest.NewWith(t, stamptest.ECDSA, s.w.clock.Now, stamptest.Usage{Other: true})
	wrong := sha512.Sum384([]byte("another block"))
	misses := 0
	for reason, set := range map[string]func(){
		"imprint": func() { s.a.Change = func(is *stamptest.Answer) { is.Imprint = wrong[:] } },
		"signer":  func() { s.a.Change = func(is *stamptest.Answer) { is.Signer = other } },
		"usage": func() {
			s.a.Change = func(is *stamptest.Answer) { is.Signer = noStamps }
			s.certs = []string{stamptest.PEM(noStamps.Root)}
		},
		"time":      func() { s.a.Change = func(is *stamptest.Answer) { is.Time = is.Time.Add(10 * time.Minute) } },
		"signature": func() { s.a.Change = func(is *stamptest.Answer) { is.Damage = true } },
		"nonce":     func() { s.a.Change = func(is *stamptest.Answer) { is.Nonce = big.NewInt(1) } },
	} {
		s.a.Change, s.certs = nil, []string{stamptest.PEM(s.a.Root)}
		set()
		watch.Look(ctx)
		misses++
		entries, _ := s.chain.stamps()
		require.Empty(t, entries, reason)
		require.Equal(t, misses, watch.misses, reason)
		switch {
		case misses < 3:
			require.Empty(t, s.alerts(), reason)
		case misses == 3:
			// Told once, at the third miss, with the reason of that miss as a word.
			require.Equal(t, map[string]any{"misses": 3, "reason": reason}, s.alerts()[StampFailedAlert])
		default:
			require.Contains(t, s.alerts(), StampFailedAlert)
			require.Equal(t, 1, s.w.told.raised[StampFailedAlert])
		}
		s.w.clock.Add(time.Minute)
	}
	// Certificates that do not read are a miss too, and nothing is asked then.
	asked := s.a.Asked
	for _, none := range [][]string{{"no certificates"}, nil, {"sha384:00"}, {stamptest.PEM(s.a.Root), "sha384:zz"}} {
		s.a.Change, s.certs = nil, none
		watch.Look(ctx)
		misses++
		require.Equal(t, asked, s.a.Asked)
		require.Equal(t, misses, watch.misses)
	}
	entries, _ := s.chain.stamps()
	require.Empty(t, entries)
	require.Len(t, s.chain.blocks, 1, "nothing was written")

	// A token that holds ends the alert.
	by := sha512.Sum384(s.a.Cert.Raw)
	s.certs = []string{"sha384:" + hex.EncodeToString(by[:])}
	s.w.clock.Add(time.Minute)
	watch.Look(ctx)
	entries, _ = s.chain.stamps()
	require.Len(t, entries, 1)
	require.Empty(t, s.alerts())
	require.Zero(t, watch.misses)
}

func TestStampWatch_AnAuthorityThatIsAway(t *testing.T) {
	s := newSending(t)
	st := newStamping(t)
	st.w, st.chain.now = s.w, s.w.clock.Now
	st.a.Now = s.w.clock.Now
	watch := st.watch()
	ctx := t.Context()
	st.a.Away = true
	sent := int64(0)
	for try := 1; try <= 4; try++ {
		watch.Look(ctx)
		if try < 3 {
			require.Empty(t, st.alerts(), try)
		} else {
			require.Equal(t, map[string]any{"misses": 3, "reason": "away"}, st.alerts()[StampFailedAlert])
		}
		// No batch waits for the authority.
		s.d.Add(t, s.run, 1)
		last := s.d.Seal(t, s.run)
		_, err := s.c.Take(ctx, anna, batchOf(t, s.d, s.run, sent+1, last))
		require.NoError(t, err, try)
		sent = last
		s.w.clock.Add(time.Minute)
	}
	require.Equal(t, 4, st.a.Asked)
	entries, _ := st.chain.stamps()
	require.Empty(t, entries)

	// It is back. And with the authority off, an alert that stands is ended.
	st.a.Away = false
	watch.Look(ctx)
	entries, _ = st.chain.stamps()
	require.Len(t, entries, 1)
	require.Empty(t, st.alerts())
	st.a.Away = true
	st.w.clock.Add(time.Hour)
	for range 3 {
		watch.Look(ctx)
		st.w.clock.Add(time.Minute)
	}
	require.Contains(t, st.alerts(), StampFailedAlert)
	st.address = ""
	watch.Look(ctx)
	require.Empty(t, st.alerts())
}

func TestStampWatch_TheLedgerIsAway(t *testing.T) {
	s := newStamping(t)
	watch := s.watch()
	ctx := t.Context()
	s.chain.down = true
	for range 4 {
		watch.Look(ctx)
		s.w.clock.Add(time.Minute)
	}
	// The authority missed nothing: it was not even asked, and nobody is told that it fails.
	require.Zero(t, s.a.Asked)
	require.Empty(t, s.alerts())
	s.chain.down = false
	watch.Look(ctx)
	entries, _ := s.chain.stamps()
	require.Len(t, entries, 1)
}

func TestStampWatch_TheCertificateEnds(t *testing.T) {
	s := newStamping(t)
	ctx := t.Context()
	watch := s.watch()
	watch.Look(ctx)
	require.Empty(t, s.alerts(), "ten years are left")

	soon := stamptest.NewWith(t, stamptest.ECDSA, s.w.clock.Now, stamptest.Usage{Until: s.w.clock.Now().Add(100*24*time.Hour + 2*time.Hour)})
	s.a.Change = func(is *stamptest.Answer) { is.Signer = soon }
	s.certs = []string{stamptest.PEM(soon.Root)}
	s.w.clock.Add(time.Hour)
	watch.Look(ctx)
	entries, _ := s.chain.stamps()
	require.Len(t, entries, 2, "the token still holds")
	data := s.alerts()[StampCertAlert]
	require.EqualValues(t, 100, data["days"])
	require.Equal(t, soon.Cert.NotAfter.UTC().Format(time.RFC3339), data["not_after"])
	require.NotContains(t, s.alerts(), StampFailedAlert)

	// Another certificate with years left ends it.
	s.a.Change, s.certs = nil, []string{stamptest.PEM(s.a.Root)}
	s.w.clock.Add(time.Hour)
	watch.Look(ctx)
	require.Empty(t, s.alerts())
}
