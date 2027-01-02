//go:build integration

package app

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/testkit"
	ingestion "github.com/iRavenIO/vor/internal/ingest"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/note"
	"github.com/iRavenIO/vor/internal/persons"
	querying "github.com/iRavenIO/vor/internal/query"
	"github.com/iRavenIO/vor/internal/segment"
	"github.com/iRavenIO/vor/internal/store"
)

const (
	deviceOne = "0192f0c4-0000-7000-8000-000000000001"
	deviceTwo = "0192f0c4-0000-7000-8000-000000000002"
)

// sending is a copy of the ingest service on the stack. Its tables are kept when a test says so.
type sending struct {
	*setup
	issuer *testkit.Issuer
	reader ledger.Reader
	alerts *alerted
	log    *bytes.Buffer
	// meet is given to the object store of every copy that is made after it is set.
	meet *meeting
	// twoPersons is the setting vor.delete.two_person.
	twoPersons bool
	// delay is the setting vor.retention.delay_days.
	delay int64
	// judged, when it is there, is the clock by which a copy that is made later judges what may end.
	judged clock.Clock
}

// held is the object store of a copy, with two ways to trouble the writing of segments.
type held struct {
	*blob.Store
	// down refuses every segment.
	down atomic.Bool
	// meet, when it is there, lets the first segment through only when another one waits beside it.
	meet *meeting
}

// meeting holds the first two that come until both are there. Whoever comes later passes.
type meeting struct {
	at  chan struct{}
	met atomic.Bool
}

func (m *meeting) wait(ctx context.Context) error {
	if m.met.Load() {
		return nil
	}
	select {
	case m.at <- struct{}{}:
	case <-m.at:
	case <-ctx.Done():
		return ctx.Err()
	}
	m.met.Store(true)
	return nil
}

func (h *held) PutIfAbsent(ctx context.Context, key string, r io.Reader, size int64) (bool, error) {
	if strings.HasPrefix(key, "seg/") {
		if h.down.Load() {
			return false, errors.New("the object store is stopped")
		}
		if h.meet != nil {
			if err := h.meet.wait(ctx); err != nil {
				return false, err
			}
		}
	}
	return h.Store.PutIfAbsent(ctx, key, r, size)
}

type sendingCopy struct {
	*sending
	registry *ingestion.Registry
	ledger   *ledger.Ledger
	service  *ingestion.Service
	objects  *held
	// deletions finishes the tombstones. Nothing runs it: a test calls Keep.
	deletions *ingestion.Deleter
	settings  *entered
	people    *persons.Persons
	// reads is the service of the read routes, in a copy that reading made.
	reads *querying.Service
	url   string
	stop  func()
}

func (s *setup) sending(t *testing.T) *sending {
	t.Helper()
	s.migrate(t)
	objects := s.emptied(t)
	out := &sending{setup: s, issuer: testkit.NewIssuer(t, s.stack.Cache(), clock.System{}), alerts: &alerted{on: map[string]any{}}, log: &bytes.Buffer{}}
	logx.Setup(out.log, "vor", true)
	t.Cleanup(func() { logx.Setup(os.Stdout, "", false) })
	out.reader = s.inside(t).blocks(objects)
	return out
}

func (s *sending) copy(t *testing.T) *sendingCopy {
	t.Helper()
	p := s.inside(t)
	q, objects := s.stack.Queue(), s.stack.Blob(product)
	rows := &store.Senders{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}}
	reg := ingestion.NewRegistry(ingestion.RegistryOptions{Rows: rows, Chain: s.reader, Events: q, Alerts: s.alerts, Clock: clock.System{}})
	judged := s.judged
	if judged == nil {
		judged = clock.System{}
	}
	set := newEntered(&store.Settings{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}}, func(string) string { return "35" })
	area := &held{Store: objects, meet: s.meet}
	segments := segment.New(segment.Options{Sealed: area, Working: area, Sealer: p.sealer, Clock: clock.System{}, Tenant: s.stack.Tenant})
	deletions := &ingestion.Deleter{Rows: &store.Deletions{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}}, Chain: s.reader,
		Keys: segments, Exports: &store.Exports{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}},
		Files: area, Events: q, Clock: clock.System{}, KeepDays: func() int64 { return 35 }}
	rules := ingestion.NewRules(ingestion.RulesOptions{Rows: &store.Rules{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}},
		Chain: s.reader, Alerts: s.alerts, Events: q, Clock: judged, Moved: reg.Moved})
	notes := &ingestion.NoteKeeper{Rows: &store.Notes{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}}, Chain: s.reader, Files: objects,
		Clock: clock.System{}, Ready: rules.Ready, KeepDays: func() int64 { return 3650 }, CopyDays: func() int64 { return 35 }}
	reviews := &ingestion.ReviewKeeper{Rows: &store.Reviews{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}}, Chain: s.reader, Alerts: s.alerts,
		Clock: clock.System{}, EveryDays: func() int64 { return 0 }}
	l := ledger.New(ledger.Options{Newest: &newestHead{cache: s.stack.Cache(), tenant: s.stack.Tenant},
		Later: &store.Marks{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}}, Newer: []string{"retention", "hold", "release"}, Reader: s.reader, Marks: &store.Marks{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}},
		Alerts: s.alerts, Queue: q, Clock: clock.System{}, Pairs: pairs{p}, Tenant: s.stack.Tenant,
		Origin: s.issuer.Base, Gather: func() time.Duration { return 10 * time.Millisecond }, Judge: judgeAll(reg.Judge, set.Judge, rules.Judge, notes.Judge), Seen: seeAll(reg, set, rules, deletions, notes, reviews), Senders: reg.Senders})
	who := persons.New(persons.Options{Objects: objects, Sealer: p.sealer, Rows: &store.Persons{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}},
		Chain: s.reader, Ledger: l, Alerts: s.alerts, Clock: clock.System{}, Tenant: s.stack.Tenant})
	service := &ingestion.Service{Registry: reg, Ledger: l, People: who, Labels: rows, Cache: s.stack.Cache(), Clock: judged, Origin: s.issuer.Base,
		Notes: &note.Notes{Objects: objects, Sealer: p.sealer, Clock: clock.System{}, Tenant: s.stack.Tenant},
		Hints: &ingestion.Hints{Cache: s.stack.Cache(), Sealer: p.sealer, Clock: clock.System{}, Tenant: s.stack.Tenant}, AutoApprove: func() bool { return false }}
	service.Segments, service.Deletions, service.Rules, service.Kept, service.Reviews = segments, deletions, rules, notes, reviews
	notes.Ledger = l
	deletions.Range = service.Range
	service.Chain, service.Alerts, service.MaxBatch = l, s.alerts, func() int64 { return 8 << 20 }
	service.MaxWaiting, service.MaxWaitingSender = func() int64 { return 256 << 20 }, func() int64 { return 1024 << 20 }
	service.Silence = &ingestion.Silence{Rows: rows, Registry: reg, Clock: clock.System{}, Days: func() int64 { return 14 }}
	service.Accepter, service.Renewer, service.Introduced = l, l, who
	service.Again = &ingestion.Again{Rows: p.restores(), End: service.EndAgain}
	service.DelayDays = func() int64 { return s.delay }
	service.Erasures = &store.Erasures{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}}
	service.Asking = &ingestion.Asking{Rows: &store.Asked{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}}, Sealer: p.sealer,
		Tenant: s.stack.Tenant, Two: func() bool { return s.twoPersons }}
	rt := authz.NewRouter(authz.Deps{Limits: httpx.Limits{Product: product, Cache: s.stack.Cache(), Clock: clock.System{}, Proxies: 1},
		BaseURL: s.issuer.Base, InstallState: func(context.Context) (string, error) { return "installed", nil }, Verifier: s.issuer.Verifier()})
	ingestion.Register(rt, func() *ingestion.Service { return service })
	server := httptest.NewServer(rt.Public())
	ctx, cancel := context.WithCancel(context.Background())
	var running sync.WaitGroup
	running.Go(func() { l.Run(ctx) })
	running.Go(func() { reg.ReadBack(ctx) })
	// Nearly every test has none, and then it is ready at once. What there is waits for the ledger.
	_, _ = service.Again.Keep(t.Context())
	running.Go(func() { service.Again.Run(ctx) })
	stop := sync.OnceFunc(func() { server.Close(); cancel(); running.Wait() })
	t.Cleanup(stop)
	return &sendingCopy{sending: s, registry: reg, ledger: l, service: service, objects: area, deletions: deletions, settings: set, people: who, url: server.URL, stop: stop}
}

// call sends a request and gives the status and the body.
func (c *sendingCopy) call(t *testing.T, method, path, token string, body any) (int, map[string]any) {
	t.Helper()
	var in io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		require.NoError(t, err)
		in = bytes.NewReader(b)
	}
	r, err := http.NewRequestWithContext(t.Context(), method, c.url+path, in)
	require.NoError(t, err)
	r.Header.Set("Authorization", "Bearer "+token)
	if method == http.MethodPost {
		r.Header.Set("Idempotency-Key", ids.New("idk"))
	}
	answer, err := http.DefaultClient.Do(r)
	require.NoError(t, err)
	defer func() { _ = answer.Body.Close() }()
	b, err := io.ReadAll(answer.Body)
	require.NoError(t, err)
	out := map[string]any{}
	require.NoError(t, json.Unmarshal(b, &out), string(b))
	if fault, ok := out["error"].(map[string]any); ok {
		out["code"] = fault["code"]
	}
	return answer.StatusCode, out
}

// signedStatement is that of a device whose keys come from the seed.
func signedStatement(t *testing.T, seed byte, prefix record.Prefix, audience, device, nonce string) string {
	t.Helper()
	field := func(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }
	var sign []record.Signer
	var keys []record.Value
	for alg, size := range map[string]int{record.AlgMLDSA87: 32, record.AlgECDSAP384: 48} {
		s, err := record.NewSigner(alg, bytes.Repeat([]byte{seed}, size))
		require.NoError(t, err)
		sign = append(sign, s)
		keys = append(keys, record.ObjectValue(field("alg", alg), field("key_id", s.Public().ID()),
			field("public_key", base64.StdEncoding.EncodeToString(s.Public().Raw()))))
	}
	signed, err := record.Sign(prefix, record.ObjectValue(field("audience", audience), field("device_id", device),
		record.Field("keys", record.ArrayValue(keys...)), field("nonce", nonce), record.Field("previous", record.ArrayValue()),
		field("schema", strings.TrimSpace(string(prefix))), record.Field("ts", record.WholeValue(time.Now().UnixMicro()))), sign...)
	require.NoError(t, err)
	return base64.StdEncoding.EncodeToString(signed)
}

func (c *sendingCopy) nonce(t *testing.T, token string) string {
	t.Helper()
	status, answer := c.call(t, "POST", "/vor/v1/ingest/challenges", token, nil)
	require.Equal(t, 200, status, answer)
	return answer["nonce"].(string)
}

func (s *sending) acts(t *testing.T) (acts []string, text string) {
	t.Helper()
	require.NoError(t, s.reader.Blocks(t.Context(), 0, func(b *ledger.Block) error {
		for _, e := range b.Entries {
			text += string(e.Line) + "\n"
			if e.Kind == ledger.KindSender {
				act, _ := e.Value.Get("act").Text()
				acts = append(acts, act)
			}
		}
		return nil
	}))
	return acts, text
}

func TestSenders_EnrolApproveRetire(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	events := s.events(t)
	anna, ben := ids.New("usr"), ids.New("usr")
	owner, other := s.issuer.Token(t, map[string]any{"sub": anna}), s.issuer.Token(t, map[string]any{"sub": ben})
	admin := s.issuer.Token(t, map[string]any{"role": "admin"})
	enrol := func(token, statement string) (int, map[string]any) {
		return c.call(t, "POST", "/vor/v1/ingest/senders", token, map[string]any{"label": "The laptop of Anna", "statement": statement})
	}
	nonce := c.nonce(t, owner)
	for name, statement := range map[string]string{
		"for another installation": signedStatement(t, 1, record.PrefixKeyChange, "https://other.test", deviceOne, nonce),
		"a seal":                   signedStatement(t, 1, record.PrefixSeal, s.issuer.Base, deviceOne, nonce),
	} {
		status, answer := enrol(owner, statement)
		require.Equal(t, 422, status, name)
		require.Equal(t, "statement_refused", answer["code"], name)
	}
	good := signedStatement(t, 1, record.PrefixKeyChange, s.issuer.Base, deviceOne, nonce)
	status, is := enrol(owner, good)
	require.Equal(t, 201, status, is)
	require.Equal(t, "pending", is["state"])
	status, again := enrol(owner, good)
	require.Equal(t, 201, status)
	require.Equal(t, is, again)
	status, answer := enrol(owner, signedStatement(t, 2, record.PrefixKeyChange, s.issuer.Base, deviceTwo, nonce))
	require.Equal(t, 422, status, "the nonce was used")
	require.Equal(t, "statement_refused", answer["code"])
	status, answer = enrol(other, signedStatement(t, 1, record.PrefixKeyChange, s.issuer.Base, deviceOne, c.nonce(t, other)))
	require.Equal(t, 409, status)
	require.Equal(t, "sender_exists", answer["code"])

	status, answer = c.call(t, "GET", "/vor/v1/ingest/senders/"+deviceOne, other, nil)
	require.Equal(t, 404, status)
	require.Equal(t, "sender_not_found", answer["code"])
	act := "/vor/v1/acts/senders/" + is["id"].(string)
	status, _ = c.call(t, "POST", act+"/approve", owner, nil)
	require.Equal(t, 403, status)
	status, answer = c.call(t, "POST", act+"/approve", admin, map[string]any{"class": "default"})
	require.Equal(t, 200, status, answer)
	require.Equal(t, "active", answer["state"])
	require.Equal(t, "default", answer["class"])
	const reason = "She left the company."
	status, answer = c.call(t, "POST", act+"/retire", admin, map[string]any{"reason": reason})
	require.Equal(t, 200, status, answer)
	require.Equal(t, "retired", answer["state"])
	status, answer = c.call(t, "GET", "/vor/v1/ingest/senders/"+deviceOne, owner, nil)
	require.Equal(t, 200, status)
	require.Equal(t, "retired", answer["state"])

	require.NoError(t, c.registry.Keep(t.Context()))
	require.NoError(t, c.registry.Check(t.Context()))
	require.Empty(t, s.alerts.on)
	require.Equal(t, []string{"retired default"}, s.read(t, "SELECT state || ' ' || class FROM vor_sender"))
	require.Len(t, s.read(t, "SELECT key_id FROM vor_sender_key"), 2)
	require.Equal(t, []string{"The laptop of Anna"}, s.read(t, "SELECT label FROM vor_sender_label"))
	acts, lines := s.acts(t)
	require.Equal(t, []string{"enrolled", "approved", "retired"}, acts)
	var sent string
	for _, want := range []string{"enrolled", "approved", "retired"} {
		m := <-events
		require.Equal(t, "vor.sender."+want, m.Type)
		sent += string(m.Data)
		require.Nil(t, m.Actor)
	}
	notes, err := s.stack.Blob(product).List(t.Context(), "note/", "")
	require.NoError(t, err)
	require.Len(t, notes, 1)
	body, err := s.stack.Blob(product).Get(t.Context(), notes[0].Key)
	require.NoError(t, err)
	kept, err := io.ReadAll(body)
	require.NoError(t, err)
	require.NoError(t, body.Close())
	seal := s.inside(t).sealer
	place := "vor_note/" + s.stack.Tenant + "/vor/" + notes[0].Key
	_, err = seal.Open(t.Context(), "odin-vor-notes", string(kept), place+"x")
	require.Error(t, err, "it opens under its own name only")
	opened, err := seal.Open(t.Context(), "odin-vor-notes", string(kept), place)
	require.NoError(t, err)
	require.Contains(t, string(opened), reason)
	c.stop()
	for _, private := range []string{anna, ben, "The laptop", reason} {
		for where, text := range map[string]string{"ledger": lines, "events": sent, "note": string(kept), "log": s.log.String()} {
			require.NotContains(t, text, private, where)
		}
	}
}

// events gives the events of senders that are sent from now on.
func (s *sending) events(t *testing.T) <-chan queue.Message {
	t.Helper()
	return s.eventsOf(t, "odin.vor.sender.>")
}

// eventsOf gives the events of this tenant under a subject, from now on.
func (s *sending) eventsOf(t *testing.T, subject string) <-chan queue.Message {
	t.Helper()
	nc, err := nats.Connect(s.stack.Var("ODIN_QUEUE_URL"))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	cons, err := js.CreateConsumer(t.Context(), "EVENTS", jetstream.ConsumerConfig{FilterSubject: subject,
		DeliverPolicy: jetstream.DeliverNewPolicy, AckPolicy: jetstream.AckNonePolicy, InactiveThreshold: time.Minute})
	require.NoError(t, err)
	out := make(chan queue.Message, 100)
	reading, err := cons.Consume(func(m jetstream.Msg) {
		var is queue.Message
		if json.Unmarshal(m.Data(), &is) == nil && is.Tenant == s.stack.Tenant {
			out <- is
		}
	})
	require.NoError(t, err)
	t.Cleanup(reading.Stop)
	return out
}

func TestSenders_TheTablesAreACopyOfTheLedger(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	owner, admin := s.issuer.Token(t, nil), s.issuer.Token(t, map[string]any{"role": "admin"})
	var sender []string
	for i, device := range []string{deviceOne, deviceTwo} {
		status, is := c.call(t, "POST", "/vor/v1/ingest/senders", owner, map[string]any{"label": "l",
			"statement": signedStatement(t, byte(i+1), record.PrefixKeyChange, s.issuer.Base, device, c.nonce(t, owner))})
		require.Equal(t, 201, status, is)
		sender = append(sender, is["id"].(string))
	}
	require.NoError(t, c.registry.Keep(t.Context()))
	status, _ := c.call(t, "POST", "/vor/v1/acts/senders/"+sender[0]+"/retire", admin, map[string]any{"reason": "lost"})
	require.Equal(t, 200, status)
	// The copy ends after the block and before the tables.
	c.stop()
	const states = "SELECT state FROM vor_sender ORDER BY enrolled_block, device_id"
	require.Equal(t, []string{"pending", "pending"}, s.read(t, states))
	c = s.copy(t)
	state := func(device string) (int, any) {
		status, is := c.call(t, "GET", "/vor/v1/ingest/senders/"+device, owner, nil)
		return status, is["state"]
	}
	status, is := state(deviceOne)
	require.Equal(t, 200, status)
	require.Equal(t, "retired", is)
	require.NoError(t, c.registry.Keep(t.Context()))
	require.Equal(t, []string{"retired", "pending"}, s.read(t, states))
	const all = "SELECT s.id || s.device_id || s.owner_ref || s.sort || s.class || s.state || s.previous || s.enrolled_block ||" +
		" k.key_id || k.alg || k.public_key || k.from_block || k.until_block FROM vor_sender s JOIN vor_sender_key k ON k.sender_id = s.id ORDER BY 1"
	right := s.read(t, all)
	require.Len(t, right, 4)

	for name, sql := range map[string]string{
		"a state":         "UPDATE vor_sender SET state = 'active' WHERE device_id = '" + deviceOne + "'",
		"an owner":        "UPDATE vor_sender SET owner_ref = 'vp_00000000000000000000000000'",
		"a key":           "UPDATE vor_sender_key SET public_key = 'AAAA' WHERE alg = 'ml-dsa-87'",
		"a key that ends": "UPDATE vor_sender_key SET until_block = 1",
		"a row that goes": "DELETE FROM vor_sender WHERE device_id = '" + deviceTwo + "'",
	} {
		change := func() {
			_, err := s.db.Exec(t.Context(), rq.Stmt{SQL: sql})
			require.NoError(t, err)
			require.NotEqual(t, right, s.read(t, all), name)
		}
		change()
		s.alerts.seen = nil
		require.NoError(t, c.registry.Check(t.Context()), name)
		require.Contains(t, s.alerts.seen, ingestion.DifferAlert, name)
		require.Equal(t, right, s.read(t, all), name)
		require.Empty(t, s.alerts.on, name)

		c.stop()
		change()
		c = s.copy(t)
		status, _ := state(deviceOne)
		require.Equal(t, 503, status, "%s: nothing is said from tables that differ", name)
		require.NoError(t, c.registry.Keep(t.Context()), name)
		status, is := state(deviceOne)
		require.Equal(t, 200, status, name)
		require.Equal(t, "retired", is, name)
		require.Equal(t, right, s.read(t, all), name)
		require.NoError(t, c.registry.Check(t.Context()), name)
		require.Empty(t, s.alerts.on, name)
	}
	require.Equal(t, []string{"l", "l"}, s.read(t, "SELECT label FROM vor_sender_label"))
	acts, _ := s.acts(t)
	require.Equal(t, []string{"enrolled", "enrolled", "retired"}, acts)
}

// The heads route after a start, with the real stores: the cache as it was, and one that was emptied.
func TestHeads_AfterAStart(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	owner, other, admin := s.issuer.Token(t, nil), s.issuer.Token(t, map[string]any{"sub": ids.New("usr")}), s.issuer.Token(t, map[string]any{"role": "admin"})
	status, is := c.call(t, "POST", "/vor/v1/ingest/senders", owner, map[string]any{"label": "l",
		"statement": signedStatement(t, 1, record.PrefixKeyChange, s.issuer.Base, deviceOne, c.nonce(t, owner))})
	require.Equal(t, 201, status, is)
	status, _ = c.call(t, "POST", "/vor/v1/acts/senders/"+is["id"].(string)+"/approve", admin, nil)
	require.Equal(t, 200, status)

	run := "run_" + strings.ToUpper(strings.TrimPrefix(ids.New("run"), "run_"))
	place := deviceOne + "/" + run + "/"
	hash := func(text string) string { return record.HashOf([]byte(text)).String() }
	segment := func(first, last int64) error {
		field := func(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }
		_, err := c.ledger.Append(t.Context(), record.ObjectValue(field("kind", ledger.KindSegment), field("device_id", deviceOne), field("stream", run),
			record.Field("first", record.WholeValue(first)), record.Field("last", record.WholeValue(last)), field("head", hash("head")),
			field("object", fmt.Sprintf("seg/%s%012d-%012d-0123456789abcdef.seg", place, first, last)), field("object_hash", hash("a")),
			field("plain_hash", hash("b")), field("key", "key/"+place+"202612.key"),
			record.Field("seal_seq", record.WholeValue(last)), record.Field("seal_ts", record.WholeValue(1))))
		return err
	}
	heads := "/vor/v1/ingest/senders/" + deviceOne + "/heads"
	ask := func(token string) (int, map[string]any) {
		return c.call(t, "POST", heads, token, map[string]any{"streams": []string{run, "install"}})
	}
	stands := func(seq int) {
		t.Helper()
		status, answer := ask(owner)
		require.Equal(t, 200, status, answer)
		streams := answer["streams"].([]any)
		require.Len(t, streams, 2)
		one := streams[0].(map[string]any)
		require.EqualValues(t, seq, one["seq"])
		require.Equal(t, hash("head"), one["hash"])
		require.Equal(t, map[string]any{"stream": "install", "seq": 0.0, "waiting": 0.0}, streams[1])
		require.Regexp(t, "^sha384:", answer["ledger"].(map[string]any)["hash"])
	}
	require.NoError(t, segment(1, 3))
	stands(3)
	require.NoError(t, segment(4, 9))
	require.ErrorIs(t, segment(4, 9), ledger.ErrDropped)
	stands(9)
	status, answer := ask(other)
	require.Equal(t, 404, status)
	require.Equal(t, "sender_not_found", answer["code"])
	status, _ = c.call(t, "POST", heads, owner, map[string]any{"streams": []string{"../a"}})
	require.Equal(t, 400, status)

	c.stop()
	c = s.copy(t)
	stands(9)
	require.NotContains(t, s.log.String(), "heads.not_cached")
	require.NotContains(t, s.log.String(), "heads.hints_not_open")
	c.stop()
	require.NoError(t, s.stack.Cache().Del(t.Context(), "vor:head:1:{"+deviceOne+"}:"+run))
	c = s.copy(t)
	stands(9)
	require.ErrorIs(t, segment(4, 9), ledger.ErrDropped)
	require.NoError(t, segment(10, 10))
	stands(10)
}
