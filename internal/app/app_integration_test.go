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
	t.Cleanup(func() {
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
	keepEntry(t, entries, cache.Key("odin", "settings", "vor"), map[string]any{"v": 1, "values": map[string]any{}})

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
	return &program{db: s.db, sealer: seal, keys: &store.ReceiptKeys{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}}}
}

const everyKey = `SELECT epoch || ' ' || alg || ' ' || key_id || ' ' || public_key || ' ' || sealed_private || ' ' || from_block || ' ' ||
	created_at || ' ' || updated_at FROM vor_receipt_key ORDER BY epoch, alg`

// secrets are the private parts of the receipt keys, in each form in which one could be written by mistake.
func (s *setup) secrets(t *testing.T) []string {
	t.Helper()
	p := s.inside(t)
	keys, err := p.keys.All(t.Context())
	require.NoError(t, err)
	require.Len(t, keys, 2)
	var out []string
	for _, k := range keys {
		private, err := p.sealer.Open(t.Context(), sealKey, k.SealedPrivate, place(k))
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

func TestMigrate_ASecondRunChangesNothing(t *testing.T) {
	s := prepare(t)
	log := s.migrate(t)
	require.Equal(t, []string{"vor_deletion", "vor_export", "vor_mark", "vor_receipt_key", "vor_schema_migration", "vor_sender",
		"vor_sender_key"}, s.read(t, tablesOfVor))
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
	signers, err := s.inside(t).openKeys(t.Context())
	require.NoError(t, err)
	require.Len(t, signers, 2)
}

func TestOpenKeys_RefusesWhatIsNotItsOwn(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	p := s.inside(t)
	require.True(t, p.canSign(t.Context()))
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
	require.False(t, s.inside(t).canSign(t.Context()))
	put(was)
	require.True(t, s.inside(t).canSign(t.Context()))

	for _, change := range []string{
		// A sealed part of another key does not open in this place.
		"UPDATE vor_receipt_key SET sealed_private = (SELECT o.sealed_private FROM vor_receipt_key o WHERE o.alg = 'ml-dsa-87')",
		"DELETE FROM vor_receipt_key WHERE alg = 'ml-dsa-87'",
		"DELETE FROM vor_receipt_key",
	} {
		_, err := s.db.Exec(t.Context(), rq.Stmt{SQL: change})
		require.NoError(t, err)
		p := s.inside(t)
		_, err = p.openKeys(t.Context())
		require.Error(t, err, change)
		for _, secret := range secrets {
			require.False(t, strings.Contains(err.Error(), secret), "a private key is in the error")
		}
		require.False(t, p.canSign(t.Context()), change)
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
			for ready := false; !ready; {
				require.True(t, lines.Scan(), "the service ended:\n%s%s", log.String(), faults.String())
				log.WriteString(lines.Text() + "\n")
				ready = strings.Contains(lines.Text(), `"service.ready"`)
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
