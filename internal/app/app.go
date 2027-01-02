// Package app starts every service of Vör.
package app

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/install"
	"github.com/iRavenIO/odin/pkg/instance"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/migrate"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/sealer"
	"github.com/iRavenIO/odin/pkg/settings"
	"github.com/iRavenIO/odin/pkg/version"
	root "github.com/iRavenIO/vor"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/index"
	ingestion "github.com/iRavenIO/vor/internal/ingest"
	querying "github.com/iRavenIO/vor/internal/query"
	"github.com/iRavenIO/vor/internal/store"
)

const (
	product = "vor"
	// Migrate is the command that brings the tables up to date.
	Migrate = "migrate"
	// Reindex empties the index and builds it again from the ledger.
	Reindex = "reindex"

	ingest = "ingest"
	query  = "query"

	checkEvery = 5 * time.Second
	drainFor   = 5 * time.Second
	finishIn   = 25 * time.Second
)

// Services are the run modes of the program.
var Services = []string{ingest, query}

// ErrRefused says that the installed release does not let this one start.
var ErrRefused = errors.New("the installed release refuses this one")

// The tenant names what the installation owns in the shared stores.
var tenantForm = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// boot holds the boot settings: what the program reads from its environment.
type boot struct {
	name                                       instance.Name
	baseURL, tenant, dbURL, cacheURL, queueURL string
	keyURL, keyRole, keyTokenFile              string
	httpAddr, internalAddr                     string
	proxies                                    int
	debug                                      bool
}

func readBoot(get func(string) string) (boot, error) {
	b := boot{
		keyTokenFile: get("ODIN_KEYSERVICE_TOKEN_FILE"),
		httpAddr:     ":8080",
		internalAddr: ":8081",
		proxies:      1,
		debug:        get("ODIN_LOG_LEVEL") == "debug",
	}
	var name string
	needed := map[string]*string{
		"ODIN_NAME":     &name,
		"ODIN_BASE_URL": &b.baseURL, "ODIN_TENANT_ID": &b.tenant, "ODIN_VOR_DB_URL": &b.dbURL,
		"ODIN_CACHE_URL": &b.cacheURL, "ODIN_QUEUE_URL": &b.queueURL, "ODIN_KEYSERVICE_URL": &b.keyURL,
	}
	if b.keyTokenFile == "" {
		needed["ODIN_KEYSERVICE_ROLE"] = &b.keyRole
	}
	var missing []string
	for name, to := range needed {
		if *to = get(name); *to == "" {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		slices.Sort(missing)
		return b, fmt.Errorf("missing boot settings: %s", strings.Join(missing, ", "))
	}
	var err error
	if b.name, err = instance.Parse(name); err != nil {
		return b, err
	}
	if !tenantForm.MatchString(b.tenant) {
		return b, errors.New("ODIN_TENANT_ID is not an id")
	}
	if v := get("ODIN_HTTP_ADDR"); v != "" {
		b.httpAddr = v
	}
	if v := get("ODIN_INTERNAL_ADDR"); v != "" {
		b.internalAddr = v
	}
	if v := get("ODIN_TRUSTED_PROXIES"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return b, errors.New("ODIN_TRUSTED_PROXIES is not a count")
		}
		b.proxies = n
	}
	return b, nil
}

type program struct {
	boot
	service string
	db      *rq.DB
	cache   cache.Client
	queue   *queue.Conn
	sealer  *sealer.Sealer
	install *install.Reader
	files   fs.FS
	// chronicle has the ledger say what happens to Vör itself. Only ingest has one.
	chronicle *chronicle
	settings  *settings.Set
	keys      *store.ReceiptKeys
	// objects are the areas of the object store, in the ingest service, once the settings are there.
	objects atomic.Pointer[areas]
	// senders does the acts on senders, in the ingest service, once the ledger is followed.
	senders atomic.Pointer[ingestion.Service]
	indexer atomic.Pointer[index.Indexer]
	// reads answers the read routes, in the query service, once the settings are there.
	reads atomic.Pointer[querying.Service]
	// written takes the number of each new block that this copy sees, for the indexer.
	written chan int64
}

// open makes the connections. The caller closes the program also when open fails.
func (p *program) open() (err error) {
	if p.db, err = rq.Open(p.dbURL); err != nil {
		return err
	}
	if p.cache, err = cache.Open(p.cacheURL, p.name); err != nil {
		return err
	}
	if p.queue, err = queue.Open(p.queueURL, p.tenant); err != nil {
		return err
	}
	if p.keyTokenFile != "" {
		p.sealer, err = sealer.OpenWithTokenFile(p.keyURL, p.keyTokenFile, p.name)
	} else {
		p.sealer, err = sealer.Open(p.keyURL, p.keyRole, p.name)
	}
	if err != nil {
		return err
	}
	p.settings = root.Settings().OpenWith(p.sealer)
	p.install = install.NewReader(p.cache, clock.System{})
	p.files = root.Migrations
	p.keys = &store.ReceiptKeys{DB: p.db, Tenant: p.tenant, Clock: clock.System{}}
	return nil
}

func (p *program) close() {
	if p.queue != nil {
		p.queue.Close()
	}
	if p.cache != nil {
		_ = p.cache.Close()
	}
}

// Run does what the first argument of the program names: a service until ctx ends, or `migrate`.
func Run(ctx context.Context, command string) error {
	b, err := readBoot(os.Getenv)
	if err != nil {
		return err
	}
	logx.Setup(os.Stdout, logx.Word(command), b.debug)
	p := &program{boot: b, service: command}
	defer p.close()
	if err := p.open(); err != nil {
		return err
	}
	state, err := p.install.State(ctx)
	if err != nil {
		return err
	}
	if err := version.CheckStart(state.Version, state.UpgradingTo); err != nil {
		return fmt.Errorf("%w: %w", ErrRefused, err)
	}
	switch command {
	case Migrate:
		return p.migrate(ctx)
	case Reindex:
		return p.reindex(ctx)
	}
	return p.serve(ctx)
}

// migrate makes the tables, the streams of the queue and the first receipt keys. What is there stays.
func (p *program) migrate(ctx context.Context) error {
	applied, err := migrate.RQLite(ctx, p.db, product, p.files)
	if err != nil {
		return err
	}
	logx.Event(ctx, "migrate.rqlite", logx.Count(len(applied)))
	if err := p.queue.EnsureStreams(ctx, product); err != nil {
		return err
	}
	if err := p.firstKeys(ctx); err != nil {
		return err
	}
	// The tables of the index. Without a trace store there is no index, and Vör works without one.
	background, stop := context.WithCancel(ctx)
	defer stop()
	trace := migrate.NewTraceStore(p.name, product, p.files, p.settings, p.cache, p.db)
	if err := p.settings.Start(background, p.cache, p.queue); err != nil {
		return err
	}
	applied, err = trace.Apply(ctx)
	if errors.Is(err, migrate.ErrNoTraceStore) {
		logx.Event(ctx, "trace_store.not_set")
		return nil
	}
	if err != nil {
		return fmt.Errorf("the tables of the index are not all made yet. Each step can be sent twice, so run again: vor migrate: %w", err)
	}
	logx.Event(ctx, "migrate.clickhouse", logx.Count(len(applied)))
	return nil
}

// tablesReady tells whether the migrations are applied and rqlite answers.
func (p *program) tablesReady(ctx context.Context) bool {
	behind, err := migrate.Behind(ctx, p.db, product, p.files)
	return err == nil && !behind && p.db.Ping(ctx) == nil
}

func (p *program) ready(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, checkEvery)
	defer cancel()
	return p.settings.Ready() && p.tablesReady(ctx) && p.cache.Ping(ctx) == nil && p.queue.Ping(ctx) == nil &&
		(p.service != ingest || p.storesOpen())
}

// router registers the routes of the service.
func (p *program) router() *authz.Router {
	verifier := credential.NewVerifier(credential.Config{BaseURL: p.baseURL, Tenant: p.tenant}, p.cache, clock.System{})
	rt := authz.NewRouter(authz.Deps{
		Limits:       httpx.Limits{Product: product, Cache: p.cache, Clock: clock.System{}, Proxies: p.proxies},
		BaseURL:      p.baseURL,
		InstallState: p.install.Phase,
		Verifier:     verifier,
	})
	if p.service == query {
		rt.Handle("GET /vor/v1/keys", p.listKeys, authz.Rule{AllowAnonymous: true})
		querying.Register(rt, p.reads.Load)
	}
	if p.service == ingest {
		ingestion.Register(rt, p.senders.Load)
	}
	return rt
}

// health adds the two health routes to the internal port.
func health(next http.Handler, ready func() bool) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", next)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !ready() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	return mux
}

// serve answers on both ports until ctx ends, then drains.
func (p *program) serve(ctx context.Context) error {
	// Background work outlives ctx: it is stopped only after the running requests have ended.
	background, stopBackground := context.WithCancel(context.WithoutCancel(ctx))
	var work sync.WaitGroup
	defer func() {
		stopBackground()
		work.Wait()
	}()
	if err := p.settings.Start(background, p.cache, p.queue); err != nil {
		return err
	}
	id := ids.New("cpy")
	var ready, stopping atomic.Bool
	// The stores are looked at each time: a changed setting closes them at once.
	serving := func() bool { return ready.Load() && !stopping.Load() && (p.service != ingest || p.storesOpen()) }
	work.Go(func() {
		// An upgrade counts this copy only while it is ready.
		version.Report(background, p.cache, product, p.service, id, serving)
	})

	check := func() {
		now := p.ready(ctx)
		if !ready.Swap(now) && now {
			logx.Event(ctx, "service.ready")
		}
	}
	rt := p.router()
	metrics := &httpx.Metrics{}
	metrics.Gauge("vor_segments_orphaned_total", func() float64 {
		if s := p.senders.Load(); s != nil {
			return s.Orphans()
		}
		return 0
	})
	metrics.Gauge("vor_index_segments_unread_total", func() float64 {
		if x := p.indexer.Load(); x != nil {
			return x.Unread()
		}
		return 0
	})
	metrics.Gauge("vor_index_members_unknown_total", func() float64 {
		if x := p.indexer.Load(); x != nil {
			return x.UnknownMembers()
		}
		return 0
	})
	for name, kind := range map[string]string{"vor_runs_unstarted": domain.Unstarted, "vor_runs_outside_tools": domain.Outside} {
		metrics.Gauge(name, func() float64 {
			if x := p.indexer.Load(); x != nil {
				return x.Found(kind)
			}
			return 0
		})
	}
	metrics.Gauge("vor_ledger_known_ignored_total", func() float64 {
		if s := p.senders.Load(); s != nil {
			return s.Ignored()
		}
		return 0
	})
	metrics.Gauge("vor_waiting_aged_total", func() float64 {
		if s := p.senders.Load(); s != nil {
			return s.Aged()
		}
		return 0
	})
	internal := http.NewServeMux()
	internal.Handle("/", metrics.Count(rt.Internal()))
	internal.Handle("GET /metrics", metrics)
	failed := make(chan error, 3)
	if p.service == ingest {
		work.Go(func() {
			if err := p.keepLedger(background); err != nil {
				failed <- err
			}
		})
	}
	if p.service == query {
		work.Go(func() { p.keepReads(background) })
	}
	var servers []*http.Server
	defer func() {
		for _, s := range servers {
			_ = s.Close()
		}
	}()
	listen := func(address string, h http.Handler) error {
		l, err := net.Listen("tcp", address)
		if err != nil {
			return err
		}
		s := &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second}
		servers = append(servers, s)
		work.Go(func() {
			if err := s.Serve(l); !errors.Is(err, http.ErrServerClosed) {
				failed <- err
			}
		})
		return nil
	}
	if err := listen(p.httpAddr, metrics.Count(rt.Public())); err != nil {
		return err
	}
	if err := listen(p.internalAddr, health(internal, serving)); err != nil {
		return err
	}

	tick := time.NewTicker(checkEvery)
	defer tick.Stop()
	for check(); ctx.Err() == nil; {
		select {
		case <-tick.C:
			check()
		case err := <-failed:
			return err
		case <-ctx.Done():
		}
	}

	stopping.Store(true)
	<-time.After(drainFor) // the entry stops sending requests here once /readyz fails
	end, cancel := context.WithTimeout(background, finishIn)
	defer cancel()
	ended := make([]error, len(servers))
	var closing sync.WaitGroup
	for i, s := range servers {
		closing.Go(func() { ended[i] = s.Shutdown(end) })
	}
	closing.Wait()
	return errors.Join(ended...)
}
