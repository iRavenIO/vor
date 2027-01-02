package ingest

import (
	"context"
	"crypto/sha512"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"math/big"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/stamp"
)

const (
	// StampFailedAlert is raised after stampMisses tries in a row that gave no token that holds. A token that holds ends it.
	StampFailedAlert = "vor.timestamp.failed"
	// StampCertAlert is raised while the certificate that signs the tokens ends within stampCertDays.
	StampCertAlert = "vor.timestamp.cert_ends"
	stampMisses    = 3
	stampCertDays  = 180
	// stampWithin is how far the time of a token may be from the clock of this copy.
	stampWithin = 5 * time.Minute
	// stampLook is how often the watch looks whether a stamp is due. After a miss this is also when it asks again.
	stampLook = time.Minute
)

// Blocks reads the blocks of the ledger after block n. ledger.Reader is one.
type Blocks interface {
	Blocks(ctx context.Context, n int64, each func(b *ledger.Block) error) error
}

// StampWatch asks an authority outside for a time stamp token over the newest block, checks the token, and writes it into
// the ledger. Only the hash of the block leaves the installation. It holds no batch back: it runs beside them.
type StampWatch struct {
	Chain  Appender
	Blocks Blocks
	Alerts ledger.Alerts
	Clock  clock.Clock
	// Address is the https address of the authority, or empty: then nothing is asked. Certs are its certificates, each
	// as PEM or as the hash of one that comes with the tokens, and Every is the time between two stamps.
	Address func() string
	Certs   func() []string
	Every   func() time.Duration
	// Ask asks the authority. stamp.Ask is it, with a transport of its own in a test.
	Ask func(ctx context.Context, address string, hash []byte) ([]byte, *big.Int, error)

	// read is the newest block that was read, with its epoch and its hash. stamped is the time of the newest block that
	// holds a time stamp, whichever copy wrote it.
	read    int64
	epoch   int64
	hash    record.Hash
	stamped time.Time
	// misses are the tries in a row without a token that holds.
	misses       int
	failed, ends bool
}

func (w *StampWatch) alert(ctx context.Context, key string, held *bool, on bool, data map[string]any) {
	if on == *held || w.Alerts == nil {
		return
	}
	var err error
	if on {
		err = w.Alerts.Raise(ctx, key, data)
	} else {
		err = w.Alerts.Clear(ctx, key)
	}
	if err != nil {
		logx.Event(ctx, "stamp.alert_not_told")
		return
	}
	*held = on
}

// reasonOfStamp names why a try gave no token, as a word. No address and no part of a token is in it.
func reasonOfStamp(err error) logx.Word {
	switch {
	case errors.Is(err, stamp.ErrAddress):
		return "address"
	case errors.Is(err, stamp.ErrForm):
		return "form"
	case errors.Is(err, stamp.ErrImprint):
		return "imprint"
	case errors.Is(err, stamp.ErrNonce):
		return "nonce"
	case errors.Is(err, stamp.ErrSigner):
		return "signer"
	case errors.Is(err, stamp.ErrUsage):
		return "usage"
	case errors.Is(err, stamp.ErrSignature):
		return "signature"
	case errors.Is(err, stamp.ErrTime):
		return "time"
	}
	return "away"
}

func (w *StampWatch) missed(ctx context.Context, err error) {
	w.misses++
	reason := reasonOfStamp(err)
	logx.Event(ctx, "stamp.missed", logx.ErrorKind(reason))
	w.alert(ctx, StampFailedAlert, &w.failed, w.misses >= stampMisses, map[string]any{"misses": w.misses, "reason": string(reason)})
}

// follow reads the blocks that came since the last look.
func (w *StampWatch) follow(ctx context.Context) error {
	return w.Blocks.Blocks(ctx, w.read, func(b *ledger.Block) error {
		w.read, w.epoch, w.hash = b.N, b.Epoch, b.Hash
		for _, e := range b.Entries {
			if e.Kind == ledger.KindTimestamp {
				w.stamped = time.UnixMicro(b.At)
			}
		}
		return nil
	})
}

// Look writes a time stamp when one is due.
func (w *StampWatch) Look(ctx context.Context) {
	address := w.Address()
	if address == "" {
		// Off: nothing is asked, and nothing is missed.
		w.misses = 0
		w.alert(ctx, StampFailedAlert, &w.failed, false, nil)
		w.alert(ctx, StampCertAlert, &w.ends, false, nil)
		return
	}
	if err := w.follow(ctx); err != nil {
		if ctx.Err() == nil {
			logx.Event(ctx, "stamp.ledger_not_read", logx.ErrorKind("ledger"))
		}
		return
	}
	now := w.Clock.Now()
	if w.read == 0 || (!w.stamped.IsZero() && now.Sub(w.stamped) < w.Every()) {
		return
	}
	chain, pins, err := stamp.Trusted(w.Certs())
	if err != nil {
		w.missed(ctx, stamp.ErrSigner)
		return
	}
	token, nonce, err := w.Ask(ctx, address, w.hash[:])
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		w.missed(ctx, err)
		return
	}
	// Nothing of the token is written before every check holds.
	is, err := stamp.Parse(token)
	if err != nil {
		w.missed(ctx, err)
		return
	}
	cert, err := is.Verify(stamp.Check{Imprint: w.hash[:], Nonce: nonce, Chain: chain, Pins: pins, Now: w.Clock.Now(),
		Within: stampWithin})
	if err != nil {
		w.missed(ctx, err)
		return
	}
	by := sha512.Sum384(cert.Raw)
	entry := record.ObjectValue(text("kind", ledger.KindTimestamp), record.Field("epoch", record.WholeValue(w.epoch)),
		record.Field("n", record.WholeValue(w.read)), text("hash", w.hash.String()), text("form", "rfc3161"),
		text("token", base64.StdEncoding.EncodeToString(token)), text("tsa", "sha384:"+hex.EncodeToString(by[:])))
	if _, err := w.Chain.Append(ctx, entry); err != nil {
		// The authority did its part. The next look asks again.
		logx.Event(ctx, "stamp.not_entered", logx.ErrorKind("ledger"))
		return
	}
	logx.Event(ctx, "stamp.entered")
	w.stamped, w.misses = now, 0
	w.alert(ctx, StampFailedAlert, &w.failed, false, nil)
	left := cert.NotAfter.Sub(now)
	w.alert(ctx, StampCertAlert, &w.ends, left < stampCertDays*24*time.Hour,
		map[string]any{"not_after": cert.NotAfter.UTC().Format(time.RFC3339), "days": int(left.Hours() / 24)})
}

// Run looks at once, each minute and when kick says that a setting changed, until ctx ends.
func (w *StampWatch) Run(ctx context.Context, kick <-chan struct{}) {
	tick := time.NewTicker(stampLook)
	defer tick.Stop()
	for {
		w.Look(ctx)
		select {
		case <-ctx.Done():
			return
		case <-kick:
		case <-tick.C:
		}
	}
}
