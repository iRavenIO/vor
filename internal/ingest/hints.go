package ingest

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha512"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/sealer"
	"github.com/iRavenIO/vor/internal/domain"
)

const (
	hintSealKey = "odin-vor-streams"
	hintKeySize = 32
	// hintsAfter is how long the hints are left alone after the cache or the key service failed.
	hintsAfter = time.Minute
)

// Sealer seals the key of the hints. *sealer.Sealer is one.
type Sealer interface {
	Seal(ctx context.Context, key string, plain []byte, aad string) (string, error)
	Open(ctx context.Context, key, sealed, aad string) ([]byte, error)
}

// Hints notes in the cache where the heads stand, so that a start reads less of the ledger. That no block in between names
// the stream cannot be seen from two blocks, so a hint must be one that a copy of Vör made: it has a tag, and the key of the
// tags stands in the cache sealed by the key service. Whoever can write the cache alone can only take hints away. An older
// hint put back is still true, and costs reading.
type Hints struct {
	Cache  cache.Client
	Sealer Sealer
	Clock  clock.Clock
	Tenant string

	mu  sync.Mutex
	key []byte
	// failed is when the key could not be had. It is not asked for again at once: a request may need a hundred hints.
	failed time.Time
}

// hint says that block names the head of a stream, and that no block after it does, up to block upto. The hash of upto ties
// it to this ledger, so that nothing counts of another one, or of what an older store was written over.
type hint struct {
	Block int64  `json:"block"`
	Upto  int64  `json:"upto"`
	Hash  string `json:"upto_hash"`
	Tag   []byte `json:"tag"`
	// unsigned is set for a hint of the index, which names no hash of a block. It is never in the cache.
	unsigned bool
}

func hintKey(epoch int64, id streamID) string {
	return cache.Key("vor", "head", strconv.FormatInt(epoch, 10), "{"+id.device+"}", id.stream)
}

func (h *Hints) tag(key []byte, name string, at hint) []byte {
	mac := hmac.New(sha512.New384, key)
	fmt.Fprintf(mac, "vor-head/v1\n%s\n%s\n%d\n%d\n%s", h.Tenant, name, at.Block, at.Upto, at.Hash)
	return mac.Sum(nil)
}

var errNoHints = errors.New("the key of the hints could not be had a moment ago")

// secret gives the key of the tags, and remembers for a while that there was none.
func (h *Hints) secret(ctx context.Context) ([]byte, error) {
	h.mu.Lock()
	known, failed := h.key, h.failed
	h.mu.Unlock()
	if known != nil {
		return known, nil
	}
	if !failed.IsZero() && h.Clock.Now().Sub(failed).Abs() < hintsAfter {
		return nil, errNoHints
	}
	key, err := h.find(ctx)
	h.mu.Lock()
	defer h.mu.Unlock()
	if err != nil {
		h.failed = h.Clock.Now()
		return nil, err
	}
	h.key, h.failed = key, time.Time{}
	return key, nil
}

// find opens the key that stands in the cache. The first copy that needs one makes it, and one that does not open is
// replaced: all that it costs is the reading that the hints spare.
func (h *Hints) find(ctx context.Context) ([]byte, error) {
	name := cache.Key("vor", "head-key")
	place := "vor_head_key/" + h.Tenant + "/" + name
	sealed, there, err := h.Cache.Get(ctx, name)
	if err != nil {
		return nil, err
	}
	if there {
		key, err := h.open(ctx, sealed, place)
		if !errors.Is(err, sealer.ErrOpen) {
			return key, err
		}
		logx.Event(ctx, "heads.hint_key_replaced")
		if err := h.Cache.Del(ctx, name); err != nil {
			return nil, err
		}
	}
	fresh := make([]byte, hintKeySize)
	_, _ = rand.Read(fresh) // never fails
	if sealed, err = h.Sealer.Seal(ctx, hintSealKey, fresh, place); err != nil {
		return nil, err
	}
	if _, err = h.Cache.SetNX(ctx, name, sealed, 0); err != nil {
		return nil, err
	}
	// Another copy may have been first.
	if sealed, there, err = h.Cache.Get(ctx, name); err != nil || !there {
		return nil, errors.Join(err, errors.New("the key of the hints did not stay"))
	}
	return h.open(ctx, sealed, place)
}

func (h *Hints) open(ctx context.Context, sealed, place string) ([]byte, error) {
	key, err := h.Sealer.Open(ctx, hintSealKey, sealed, place)
	if err == nil && len(key) != hintKeySize {
		return nil, sealer.ErrOpen
	}
	return key, err
}

// read gives the hint of a stream. A cache that fails, or holds what no copy made, is as good as an empty one.
func (h *Hints) read(ctx context.Context, epoch int64, id streamID, is domain.Sender) (hint, bool) {
	name := hintKey(epoch, id)
	raw, there, err := h.Cache.Get(ctx, name)
	var at hint
	if err != nil || !there || json.Unmarshal([]byte(raw), &at) != nil || at.Block < is.Block || at.Upto < at.Block {
		return hint{}, false
	}
	key, err := h.secret(ctx)
	if err != nil {
		logx.Event(ctx, "heads.hints_not_open")
		return hint{}, false
	}
	return at, hmac.Equal(at.Tag, h.tag(key, name, at))
}

func (h *Hints) write(ctx context.Context, epoch int64, id streamID, at hint) error {
	key, err := h.secret(ctx)
	if err != nil {
		return err
	}
	name := hintKey(epoch, id)
	at.Tag = h.tag(key, name, at)
	raw, err := json.Marshal(at)
	if err != nil {
		return err
	}
	return h.Cache.Set(ctx, name, string(raw), headLife)
}
