package app

import (
	"context"
	"sync/atomic"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/store"
)

func (p *program) restores() *store.Restores {
	return &store.Restores{DB: p.db, Tenant: p.tenant, Clock: clock.System{}}
}

// begun looks for restores that the tables do not know yet, and empties them for each: they speak of blocks that are gone.
// Every copy does it at each start, so a restore counts also when the copy that accepted it ended right after it.
func begun(ctx context.Context, rows *store.Restores, chain ledger.Reader) error {
	epoch, _, err := rows.Known(ctx)
	if err != nil {
		return err
	}
	for {
		b, err := chain.Begins(ctx, epoch)
		if err != nil || b == nil {
			return err
		}
		if by, from, ok := b.Accepted(); ok {
			if err := rows.Begin(ctx, b.Epoch, from, by); err != nil {
				return err
			}
			logx.Event(ctx, "ledger.tables_emptied")
		}
		epoch = b.Epoch
	}
}

// currentIndex is the index as long as it speaks of this ledger. After a restore it is emptied first, and until then it gives
// nothing: it would name blocks that are gone.
type currentIndex struct {
	*store.Index
	restores *store.Restores
	empty    func(ctx context.Context) error
	current  atomic.Bool
}

func newCurrentIndex(rows *store.Index, restores *store.Restores) *currentIndex {
	return &currentIndex{Index: rows, restores: restores, empty: rows.Empty}
}

// settle empties the index when a restore came since it was last emptied.
func (x *currentIndex) settle(ctx context.Context) error {
	if x.current.Load() {
		return nil
	}
	epoch, indexed, err := x.restores.Known(ctx)
	if err != nil {
		return err
	}
	if indexed < epoch {
		if err := x.empty(ctx); err != nil {
			return err
		}
		if err := x.restores.Indexed(ctx, epoch); err != nil {
			return err
		}
		logx.Event(ctx, "index.emptied")
	}
	x.current.Store(true)
	return nil
}

func (x *currentIndex) Reached(ctx context.Context) (int64, error) {
	if err := x.settle(ctx); err != nil {
		return 0, err
	}
	return x.Index.Reached(ctx)
}

func (x *currentIndex) Newest(ctx context.Context, device, stream string) (block, reached int64, found bool, err error) {
	if !x.current.Load() {
		return 0, 0, false, domain.ErrNoIndex
	}
	return x.Index.Newest(ctx, device, stream)
}

func (x *currentIndex) Held(ctx context.Context, device, stream string, first, last int64) (map[int64][16]byte, int64, error) {
	if !x.current.Load() {
		return nil, 0, domain.ErrNoIndex
	}
	return x.Index.Held(ctx, device, stream, first, last)
}

func (x *currentIndex) Covering(ctx context.Context, device, stream string, seq int64) (block int64, object string, found bool, err error) {
	if !x.current.Load() {
		return 0, "", false, domain.ErrNoIndex
	}
	return x.Index.Covering(ctx, device, stream, seq)
}

func (x *currentIndex) About(ctx context.Context, device, stream string) ([]int64, error) {
	if !x.current.Load() {
		return nil, domain.ErrNoIndex
	}
	return x.Index.About(ctx, device, stream)
}

func (x *currentIndex) Stamps(ctx context.Context, first, last int64, most int) ([]int64, error) {
	if !x.current.Load() {
		return nil, domain.ErrNoIndex
	}
	return x.Index.Stamps(ctx, first, last, most)
}
