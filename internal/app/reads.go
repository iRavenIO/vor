package app

import (
	"context"
	"time"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/vor/internal/export"
	"github.com/iRavenIO/vor/internal/note"
	querying "github.com/iRavenIO/vor/internal/query"
	"github.com/iRavenIO/vor/internal/segment"
	"github.com/iRavenIO/vor/internal/store"
)

// sweepExports is how often the query service looks for exports whose files must go.
const sweepExports = time.Minute

// keepReads gives the read routes their stores once the settings are there, and holds them until ctx ends. The stores are
// opened when a request needs them, so a store that is away fails that request and no other. Meanwhile it removes the
// files of the exports whose time is over.
func (p *program) keepReads(ctx context.Context) {
	for !p.settings.Ready() {
		select {
		case <-ctx.Done():
			return
		case <-time.After(checkEvery):
		}
	}
	t := &trace{p: p}
	defer t.close()
	o := p.readAreas()
	chain := p.blocks(o.of(sealed))
	reads := &querying.Service{
		Senders: p.senderRows(),
		Index:   p.indexRows(t),
		Segments: segment.New(segment.Options{Sealed: o.of(sealed), Working: o.of(working), Sealer: p.sealer, Clock: clock.System{},
			Tenant: p.tenant}),
		Chain:     chain,
		Marks:     &store.Marks{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Deletions: store.Withheld{Deletions: &store.Deletions{DB: p.db, Tenant: p.tenant, Clock: clock.System{}}, Restores: p.restores()},
		Notes:     &store.Notes{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Texts:     &note.Reader{Objects: o.of(working), Opener: p.sealer, Tenant: p.tenant},
		Holds:     &store.Rules{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Classes:   &store.Rules{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Reviews:   &store.Reviews{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Accesses:  p.indexRows(t),
		Commands:  p.queue,
		Clock:     clock.System{},
	}
	exports := &export.Service{Runs: reads, Index: p.indexRows(t), Chain: chain, Files: o.of(working), Sealed: o.of(sealed),
		Rows: p.exportRows(), Commands: p.queue, Clock: clock.System{}, Tenant: p.tenant, Origin: p.baseURL,
		KeepHours: func() int64 { return p.settings.Int("vor.export.keep_hours") }}
	reads.Exports = exports
	p.reads.Store(reads)
	defer p.reads.Store(nil)
	again := time.NewTicker(sweepExports)
	defer again.Stop()
	for {
		exports.Sweep(ctx)
		select {
		case <-ctx.Done():
			return
		case <-again.C:
		}
	}
}
