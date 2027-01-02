package app

import (
	"context"
	"time"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/vor/internal/ledger"
	querying "github.com/iRavenIO/vor/internal/query"
	"github.com/iRavenIO/vor/internal/segment"
	"github.com/iRavenIO/vor/internal/store"
)

// keepReads gives the read routes their stores once the settings are there, and holds them until ctx ends. The stores are
// opened when a request needs them, so a store that is away fails that request and no other.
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
	p.reads.Store(&querying.Service{
		Senders: p.senderRows(),
		Index:   p.indexRows(t),
		Segments: segment.New(segment.Options{Sealed: o.of(sealed), Working: o.of(working), Sealer: p.sealer, Clock: clock.System{},
			Tenant: p.tenant}),
		Chain: ledger.Reader{Objects: o.of(sealed), Keys: p.epochKeys},
		Marks: &store.Marks{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
	})
	<-ctx.Done()
	p.reads.Store(nil)
}
