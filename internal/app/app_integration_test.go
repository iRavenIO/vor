//go:build integration

// The tests that need tables are all in this package and run one after the other, because the names of the tables are
// fixed. A test that finds tables of Vör in the stack does not run, so nothing that was there before is changed.
package app

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/sealer"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/store"
)

const tablesOfVor = `SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'vor\_%' ESCAPE '\' ORDER BY name`

type setup struct {
	stack   *testkit.Env
	db      *rq.DB
	program string
	env     []string
}

// prepare builds the program and gives it an empty database. The tables and the entries that the test sets are removed
// at the end, also when it fails. The stream VOR stays.
func prepare(t *testing.T) *setup {
	t.Helper()
	ctx, stack := context.Background(), testkit.Stack(t)
	s := &setup{stack: stack}
	var err error
	s.db, err = rq.Open(stack.Var("ODIN_VOR_DB_URL"))
	require.NoError(t, err)
	if found := s.read(t, tablesOfVor); len(found) != 0 {
		t.Skipf("NOT RUN: the stack already holds %d tables of Vör", len(found))
	}
	traced := stack.ClickHouse("default")
	t.Cleanup(func() {
		require.NoError(t, traced.Exec(ctx, "DROP DATABASE IF EXISTS "+stack.Name().Database(product)+" SYNC"))
		var drop []rq.Stmt
		for _, name := range s.read(t, tablesOfVor) {
			drop = append(drop, rq.Stmt{SQL: "DROP TABLE " + name})
		}
		if len(drop) > 0 {
			_, err := s.db.Exec(ctx, drop...)
			require.NoError(t, err)
		}
	})

	entries := stack.Cache()
	keepEntry(t, entries, cache.Key("odin", "install"), map[string]any{"v": 1, "state": "installed", "version": "0.0.0",
		"upgrading_to": "", "tenant": stack.Tenant})
	// This stands in for Odin's config service.
	keepEntry(t, entries, cache.Key("odin", "settings", "vor"), map[string]any{"v": 1, "values": s.values(t)})

	s.program = filepath.Join(t.TempDir(), "vor")
	// With the race detector: a program that touches one thing from two sides at once fails here, and not some day.
	out, err := exec.Command("go", "build", "-race", "-o", s.program, "../../cmd/vor").CombinedOutput()
	require.NoError(t, err, string(out))
	s.env = append(os.Environ(), "ODIN_NAME="+stack.Name().String(), "ODIN_TENANT_ID="+stack.Tenant,
		"ODIN_KEYSERVICE_TOKEN_FILE="+stack.KeyServiceTokenFile())
	for _, name := range []string{"ODIN_BASE_URL", "ODIN_VOR_DB_URL", "ODIN_CACHE_URL", "ODIN_QUEUE_URL", "ODIN_KEYSERVICE_URL"} {
		s.env = append(s.env, name+"="+stack.Var(name))
	}
	return s
}

// values are the settings of the development stack's object store.
func (s *setup) values(t *testing.T) map[string]any {
	t.Helper()
	seal, err := sealer.OpenWithTokenFile(s.stack.Var("ODIN_KEYSERVICE_URL"), s.stack.KeyServiceTokenFile(), s.stack.Name())
	require.NoError(t, err)
	value := func(v any) map[string]any { return map[string]any{"value": v, "version": 1} }
	out := map[string]any{objectStore + "path_style": value(true)}
	for name, from := range map[string]string{"endpoint": "DEV_OBJECT_STORE_ENDPOINT", "region": "DEV_OBJECT_STORE_REGION",
		"bucket": "DEV_OBJECT_STORE_BUCKET", "access_key": "DEV_OBJECT_STORE_ACCESS_KEY"} {
		out[objectStore+name] = value(s.stack.Var(from))
	}
	for name, from := range map[string]string{objectStore + "secret_key": "DEV_OBJECT_STORE_SECRET_KEY", traceStore + "password": "DEV_TRACE_STORE_PASSWORD"} {
		sealed, err := seal.Seal(context.Background(), "odin-vor-settings", []byte(s.stack.Var(from)), "settings/"+name)
		require.NoError(t, err)
		out[name] = value(map[string]string{"sealed": sealed})
	}
	// The trace store holds the index.
	out[traceStore+"endpoint"], out[traceStore+"user"] = value(s.stack.Var("DEV_TRACE_STORE_NATIVE")), value(s.stack.Var("DEV_TRACE_STORE_USER"))
	out[traceStore+"secure"] = value(false)
	return out
}

// keepEntry writes a shared entry, and at the end puts the one before back with its time to live, or removes it.
func keepEntry(t *testing.T, c cache.Client, key string, v any) {
	t.Helper()
	ctx := context.Background()
	was, found, err := c.Get(ctx, key)
	require.NoError(t, err)
	got, err := c.Run(ctx, cache.NewScript("return redis.call('PTTL', KEYS[1])"), []string{key})
	require.NoError(t, err)
	left, ok := got.(int64)
	require.True(t, ok, "the time to live cannot be read")
	t.Cleanup(func() {
		if found {
			require.NoError(t, c.Set(ctx, key, was, time.Duration(max(left, 0))*time.Millisecond))
		} else {
			require.NoError(t, c.Del(ctx, key))
		}
	})
	b, err := json.Marshal(v)
	require.NoError(t, err)
	require.NoError(t, c.Set(ctx, key, string(b), 0))
}

// read returns the first column of every row.
func (s *setup) read(t *testing.T, sql string) []string {
	t.Helper()
	rows, err := s.db.Query(context.Background(), rq.Strong, rq.Stmt{SQL: sql})
	require.NoError(t, err)
	var out []string
	for rows.Next() {
		var v string
		require.NoError(t, rows.Scan(&v))
		out = append(out, v)
	}
	return out
}

func (s *setup) migrate(t *testing.T) string {
	t.Helper()
	cmd := exec.Command(s.program, "migrate")
	cmd.Env = s.env
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, string(out))
	return string(out)
}

// inside is the program without a service, on the same stores.
func (s *setup) inside(t *testing.T) *program {
	t.Helper()
	seal, err := sealer.OpenWithTokenFile(s.stack.Var("ODIN_KEYSERVICE_URL"), s.stack.KeyServiceTokenFile(), s.stack.Name())
	require.NoError(t, err)
	return &program{tenant: s.stack.Tenant, db: s.db, sealer: seal, keys: &store.ReceiptKeys{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}}}
}

const everyKey = `SELECT epoch || ' ' || alg || ' ' || key_id || ' ' || public_key || ' ' || sealed_private || ' ' || from_block || ' ' ||
	created_at || ' ' || updated_at FROM vor_receipt_key ORDER BY epoch, alg`

// secrets are the private parts of the receipt keys, in each form in which one could be written by mistake.
func (s *setup) secrets(t *testing.T) []string {
	t.Helper()
	p := s.inside(t)
	keys, err := p.keys.All(t.Context())
	require.NoError(t, err)
	require.NotEmpty(t, keys)
	var out []string
	for _, k := range keys {
		private, err := p.sealer.Open(t.Context(), sealKey, k.SealedPrivate, place(p.tenant, k))
		require.NoError(t, err)
		out = append(out, string(private), hex.EncodeToString(private), base64.StdEncoding.EncodeToString(private),
			base64.RawURLEncoding.EncodeToString(private), fmt.Sprint(private))
	}
	return out
}

func (s *setup) noSecretIn(t *testing.T, text string) {
	t.Helper()
	for _, secret := range s.secrets(t) {
		require.False(t, strings.Contains(text, secret), "a private key is written in clear")
	}
}

func TestReceiptKey_OpensInItsOwnPlaceOnly(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	p := s.inside(t)
	keys, err := p.keys.All(t.Context())
	require.NoError(t, err)
	require.Len(t, keys, 2)
	for i, k := range keys {
		_, err := p.sealer.Open(t.Context(), sealKey, k.SealedPrivate, place(p.tenant, k))
		require.NoError(t, err)
		epoch, alg := k, k
		epoch.Epoch++
		alg.Alg = keys[1-i].Alg
		for _, other := range []string{place("tnt_other", k), place(p.tenant, epoch), place(p.tenant, alg)} {
			_, err := p.sealer.Open(t.Context(), sealKey, k.SealedPrivate, other)
			require.ErrorIs(t, err, sealer.ErrOpen, other)
		}
	}
}

func TestMigrate_ASecondRunChangesNothing(t *testing.T) {
	s := prepare(t)
	log := s.migrate(t)
	require.Equal(t, []string{"vor_asked", "vor_class", "vor_deletion", "vor_deletion_again", "vor_deletion_applied", "vor_entered", "vor_erasure", "vor_erasure_again", "vor_export", "vor_hold", "vor_later_head", "vor_mark", "vor_note", "vor_note_applied", "vor_person", "vor_person_applied", "vor_person_erased", "vor_person_key",
		"vor_person_lookup", "vor_receipt_key", "vor_restored", "vor_review", "vor_review_applied", "vor_rule_applied", "vor_schema_migration", "vor_sender", "vor_sender_heard", "vor_sender_key", "vor_sender_label"}, s.read(t, tablesOfVor))
	keys := s.read(t, everyKey)
	require.Len(t, keys, 2)
	require.Contains(t, log, "receipt_keys.made")
	nc, err := nats.Connect(s.stack.Var("ODIN_QUEUE_URL"))
	require.NoError(t, err)
	defer nc.Close()
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	stream, err := js.Stream(t.Context(), "VOR")
	require.NoError(t, err)
	require.Equal(t, []string{"odin.cmd.vor.>"}, stream.CachedInfo().Config.Subjects)

	again := s.migrate(t)
	require.Equal(t, keys, s.read(t, everyKey))
	require.NotContains(t, again, "receipt_keys.made")
	s.noSecretIn(t, log+again+strings.Join(keys, "\n"))
}

// Services that are newer than this program have subjects in the shared stream that it does not know.
func TestMigrate_KeepsTheSubjectsOfNewerServices(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	nc, err := nats.Connect(s.stack.Var("ODIN_QUEUE_URL"))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	config := func() jetstream.StreamConfig {
		stream, err := js.Stream(context.Background(), "EVENTS")
		require.NoError(t, err)
		return stream.CachedInfo().Config
	}
	const newer = "odin.tomorrow.>"
	with := config()
	require.NotContains(t, with.Subjects, newer)
	with.Subjects = append(slices.Clone(with.Subjects), newer)
	_, err = js.UpdateStream(t.Context(), with)
	require.NoError(t, err)
	t.Cleanup(func() {
		without := config()
		without.Subjects = slices.DeleteFunc(slices.Clone(without.Subjects), func(s string) bool { return s == newer })
		_, err := js.UpdateStream(context.Background(), without)
		require.NoError(t, err)
	})
	s.migrate(t)
	require.ElementsMatch(t, with.Subjects, config().Subjects)
}

func TestMigrate_TwoAtOnceMakeOnePair(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	_, err := s.db.Exec(t.Context(), rq.Stmt{SQL: "DELETE FROM vor_receipt_key"})
	require.NoError(t, err)
	var both sync.WaitGroup
	faults := make([]error, 2)
	for i := range faults {
		p := s.inside(t)
		both.Go(func() { faults[i] = p.firstKeys(t.Context()) })
	}
	both.Wait()
	require.NoError(t, faults[0])
	require.NoError(t, faults[1])
	require.Len(t, s.read(t, everyKey), 2)
	opened, err := pairs{s.inside(t)}.Open(t.Context(), 1)
	require.NoError(t, err)
	require.Len(t, opened, 2)
}

func TestOpenKeys_RefusesWhatIsNotItsOwn(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	p := s.inside(t)
	_, err := pairs{p}.Open(t.Context(), 1)
	require.NoError(t, err)
	secrets := s.secrets(t)

	var was string
	rows, err := s.db.Query(t.Context(), rq.Strong, rq.Stmt{SQL: "SELECT public_key FROM vor_receipt_key WHERE alg = 'ml-dsa-87'"})
	require.NoError(t, err)
	require.True(t, rows.Next())
	require.NoError(t, rows.Scan(&was))
	put := func(public string) {
		_, err := s.db.Exec(t.Context(), rq.Stmt{SQL: "UPDATE vor_receipt_key SET public_key = ? WHERE alg = 'ml-dsa-87'", Args: []any{public}})
		require.NoError(t, err)
	}
	raw, err := base64.StdEncoding.DecodeString(was)
	require.NoError(t, err)
	raw[0] ^= 1
	put(base64.StdEncoding.EncodeToString(raw))
	_, err = p.keys.All(t.Context())
	require.ErrorContains(t, err, "not the one of its id")
	_, err = pairs{s.inside(t)}.Open(t.Context(), 1)
	require.Error(t, err)
	put(was)
	_, err = pairs{s.inside(t)}.Open(t.Context(), 1)
	require.NoError(t, err)

	for _, change := range []string{
		// A sealed part of another key does not open in this place.
		"UPDATE vor_receipt_key SET sealed_private = (SELECT o.sealed_private FROM vor_receipt_key o WHERE o.alg = 'ml-dsa-87')",
		"DELETE FROM vor_receipt_key WHERE alg = 'ml-dsa-87'",
		"DELETE FROM vor_receipt_key",
	} {
		_, err := s.db.Exec(t.Context(), rq.Stmt{SQL: change})
		require.NoError(t, err)
		p := s.inside(t)
		_, err = pairs{p}.Open(t.Context(), 1)
		require.ErrorIs(t, err, ledger.ErrKeysClosed, change)
		for _, secret := range secrets {
			require.False(t, strings.Contains(err.Error(), secret), "a private key is in the error")
		}
	}
}

func freeAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = l.Close() }()
	return l.Addr().String()
}

func TestServices_StartReadyAndStopOnSIGTERM(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	for _, service := range Services {
		t.Run(service, func(t *testing.T) {
			public, internal := freeAddress(t), freeAddress(t)
			cmd := exec.CommandContext(t.Context(), s.program, service)
			cmd.Env = append(slices.Clone(s.env), "ODIN_HTTP_ADDR="+public, "ODIN_INTERNAL_ADDR="+internal)
			pipe, err := cmd.StdoutPipe()
			require.NoError(t, err)
			var faults, log strings.Builder
			cmd.Stderr = &faults
			require.NoError(t, cmd.Start())
			t.Cleanup(func() { _ = cmd.Process.Kill() })

			// The log is read line by line, so that nothing is waited for by the clock.
			lines := bufio.NewScanner(pipe)
			await := func(events ...string) {
				for len(events) > 0 {
					require.True(t, lines.Scan(), "the service ended:\n%s%s", log.String(), faults.String())
					log.WriteString(lines.Text() + "\n")
					events = slices.DeleteFunc(events, func(e string) bool { return strings.Contains(lines.Text(), `"`+e+`"`) })
				}
			}
			if service == ingest {
				await("service.ready", "ledger.begun")
				s.firstBlock(t)
			} else {
				await("service.ready")
			}
			get := func(url string) (int, []byte) {
				answer, err := http.Get(url)
				require.NoError(t, err)
				defer func() { _ = answer.Body.Close() }()
				b, err := io.ReadAll(answer.Body)
				require.NoError(t, err)
				return answer.StatusCode, b
			}
			for path, want := range map[string]int{
				"http://" + internal + "/healthz": 200, "http://" + internal + "/readyz": 200,
				"http://" + internal + "/metrics": 200, "http://" + public + "/readyz": 404,
			} {
				status, _ := get(path)
				require.Equal(t, want, status, path)
			}
			status, body := get("http://" + public + "/vor/v1/keys")
			if service == query {
				require.Equal(t, 200, status, string(body))
				theKeys(t, body)
			} else {
				require.Equal(t, 404, status)
			}

			require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
			for lines.Scan() {
				log.WriteString(lines.Text() + "\n")
			}
			require.NoError(t, cmd.Wait(), faults.String())
			s.noSecretIn(t, log.String()+faults.String()+string(body))
		})
	}
}

// firstBlock checks the block that a new installation begins with, and removes it at the end.
func (s *setup) firstBlock(t *testing.T) {
	t.Helper()
	objects := s.stack.Blob(product)
	t.Cleanup(func() {
		all, err := objects.List(context.Background(), "", "")
		require.NoError(t, err)
		for _, o := range all {
			require.NoError(t, objects.Delete(context.Background(), o.Key))
		}
	})
	b, err := s.inside(t).blocks(objects).Block(t.Context(), 1)
	require.NoError(t, err)
	require.Equal(t, s.stack.Tenant, b.Tenant)
	require.Equal(t, s.stack.Var("ODIN_BASE_URL"), b.Origin)
	require.Len(t, b.Entries, 1)
	require.Equal(t, "epoch", b.Entries[0].Kind)
	keys, err := s.inside(t).keys.All(t.Context())
	require.NoError(t, err)
	require.Len(t, b.Entries[0].Value.Get("keys").Items(), 2)
	for i, k := range b.Entries[0].Value.Get("keys").Items() {
		id, _ := k.Get("key_id").Text()
		require.True(t, slices.ContainsFunc(keys, func(o domain.ReceiptKey) bool { return o.KeyID == id }), "key %d", i)
	}
}

func TestMarks_NeverGoBack(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	m := &store.Marks{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}}
	_, ok, err := m.Mark(t.Context())
	require.NoError(t, err)
	require.False(t, ok)
	for _, step := range []struct{ set, want domain.Mark }{
		{domain.Mark{Epoch: 1, N: 5, Hash: "five"}, domain.Mark{Epoch: 1, N: 5, Hash: "five"}},
		{domain.Mark{Epoch: 1, N: 4, Hash: "four"}, domain.Mark{Epoch: 1, N: 5, Hash: "five"}},
		{domain.Mark{Epoch: 1, N: 5, Hash: "other"}, domain.Mark{Epoch: 1, N: 5, Hash: "five"}},
		{domain.Mark{Epoch: 1, N: 6, Hash: "six"}, domain.Mark{Epoch: 1, N: 6, Hash: "six"}},
		{domain.Mark{Epoch: 2, N: 3, Hash: "three"}, domain.Mark{Epoch: 2, N: 3, Hash: "three"}},
		{domain.Mark{Epoch: 1, N: 9, Hash: "nine"}, domain.Mark{Epoch: 2, N: 3, Hash: "three"}},
	} {
		require.NoError(t, m.SetMark(t.Context(), step.set))
		got, ok, err := m.Mark(t.Context())
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, step.want, got)
	}
}

func theKeys(t *testing.T, body []byte) {
	t.Helper()
	var got struct {
		Keys []map[string]any `json:"keys"`
	}
	require.NoError(t, json.Unmarshal(body, &got))
	require.Len(t, got.Keys, 2)
	algs := []string{}
	for _, k := range got.Keys {
		require.Len(t, k, 5, "nothing beside the public parts")
		raw, err := base64.StdEncoding.DecodeString(k["public_key"].(string))
		require.NoError(t, err)
		public, err := record.NewPublicKey(k["alg"].(string), raw)
		require.NoError(t, err)
		require.Equal(t, public.ID(), k["key_id"])
		require.EqualValues(t, 1, k["epoch"])
		require.EqualValues(t, 1, k["from_block"])
		algs = append(algs, k["alg"].(string))
	}
	require.ElementsMatch(t, algorithms, algs)
}
