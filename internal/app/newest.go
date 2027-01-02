package app

import (
	"context"

	"github.com/iRavenIO/odin/pkg/cache"
)

// newestHead keeps the newest signed header of the ledger in the cache. It is signed, so whoever can write the cache can
// take it away and cannot make one.
type newestHead struct {
	cache  cache.Client
	tenant string
}

func (n *newestHead) key() string { return cache.Key("vor", "ledger", "head", n.tenant) }

func (n *newestHead) Newest(ctx context.Context) (string, bool, error) {
	return n.cache.Get(ctx, n.key())
}

func (n *newestHead) SetNewest(ctx context.Context, signed string) error {
	return n.cache.Set(ctx, n.key(), signed, 0)
}
