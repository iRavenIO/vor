//go:build integration

package app

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
)

// piped is vor-send with a folder of its own, in front of a Vör that can be away.
type piped struct {
	c                        *sendingCopy
	program, dir, token, url string
	owner                    string
	down                     atomic.Bool
	// keys answers for the public keys of Vör when the copy itself does not.
	keys http.Handler
}

func (c *sendingCopy) piped(t *testing.T, owner string) *piped {
	t.Helper()
	p := &piped{c: c, dir: filepath.Join(t.TempDir(), "log"), token: filepath.Join(t.TempDir(), "token"), owner: owner,
		program: filepath.Join(t.TempDir(), "vor-send")}
	said, err := exec.CommandContext(t.Context(), "go", "build", "-o", p.program, "../../cmd/vor-send").CombinedOutput()
	require.NoError(t, err, string(said))
	require.NoError(t, os.WriteFile(p.token, []byte(owner+"\n"), 0o600))
	to, err := url.Parse(c.url)
	require.NoError(t, err)
	proxy := httputil.NewSingleHostReverseProxy(to)
	web := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if p.down.Load() {
			panic(http.ErrAbortHandler)
		}
		if p.keys != nil && r.URL.Path == "/vor/v1/keys" {
			p.keys.ServeHTTP(w, r)
			return
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(web.Close)
	p.url = web.URL
	return p
}

func (p *piped) command(ctx context.Context, name string, in string, more ...string) *exec.Cmd {
	args := []string{name, "--dir", p.dir}
	if name != "keys" {
		args = append(args, "--address", p.url, "--audience", p.c.issuer.Base, "--token-file", p.token)
	}
	cmd := exec.CommandContext(ctx, p.program, append(args, more...)...)
	cmd.Stdin = strings.NewReader(in)
	return cmd
}

// run runs the program to its end, and gives what it said and its exit code.
func (p *piped) run(t *testing.T, name, in string, more ...string) (string, int) {
	t.Helper()
	cmd := p.command(t.Context(), name, in, more...)
	out, _ := cmd.CombinedOutput()
	return string(out), cmd.ProcessState.ExitCode()
}

// enrolled enrols the sender, compares the key ids as a person does, and approves it.
func (p *piped) enrolled(t *testing.T, admin string) (device string) {
	t.Helper()
	out, code := p.run(t, "enrol", "", "--label", "billing")
	require.Zero(t, code, out)
	first, rest, _ := strings.Cut(out, "\n")
	words := strings.Fields(first)
	require.Equal(t, []string{"is", "pending"}, words[2:], out)
	keys, code := p.run(t, "keys", "")
	require.Zero(t, code)
	require.Equal(t, rest, keys)
	status, is := p.c.call(t, "POST", "/vor/v1/acts/senders/"+words[1]+"/approve", admin, nil)
	require.Equal(t, 200, status, is)
	require.Equal(t, "service", is["sort"])
	for _, id := range is["key_ids"].([]any) {
		require.Contains(t, keys, "key "+id.(string))
	}
	out, code = p.run(t, "enrol", "")
	require.Zero(t, code, out)
	require.Contains(t, out, words[1]+" is active", "a second time changes nothing")
	return strings.Fields(keys)[1]
}

// acts are lines with the numbers from first to last.
func acts(first, last int) string {
	var out strings.Builder
	for i := first; i <= last; i++ {
		fmt.Fprintf(&out, `{"action":"invoice.sent","source_id":"%d","targets":[{"type":"invoice","id":"%d"}],"attrs":{"cents":%d}}`+"\n", i, i, i)
	}
	return out.String()
}

// written gives the numbers of the records in the folder, the stream, and the hash of the last record. What was not written
// to its end is no record.
func (p *piped) written(t *testing.T) (numbers []string, stream, head string) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(p.dir, "run_*.log"))
	require.NoError(t, err)
	require.LessOrEqual(t, len(files), 1)
	for _, f := range files {
		stream = filepath.Base(f)[:30]
		all, err := os.ReadFile(f)
		require.NoError(t, err)
		for line := range bytes.Lines(all) {
			line, whole := bytes.CutSuffix(line, []byte("\n"))
			if !whole {
				break
			}
			r, err := record.Read(line)
			require.NoError(t, err)
			id, _ := r.Get("source_id").Text()
			numbers, head = append(numbers, id), record.HashOf(line).String()
		}
	}
	return numbers, stream, head
}

// held looks that Vör holds exactly the records of the folder. The hash of the last one stands for all before it.
func (p *piped) held(t *testing.T, device string, want int) {
	t.Helper()
	numbers, stream, head := p.written(t)
	require.Len(t, numbers, want)
	for i, n := range numbers {
		require.Equal(t, fmt.Sprint(i+1), n)
	}
	status, answer := p.c.call(t, "POST", "/vor/v1/ingest/senders/"+device+"/heads", p.owner, map[string]any{"streams": []string{stream}})
	require.Equal(t, 200, status, answer)
	is := answer["streams"].([]any)[0].(map[string]any)
	require.Equal(t, []any{float64(want), head}, []any{is["seq"], is["hash"]})
}

func TestSend_ThroughAnAbsence(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	owner, _, admin := s.tokens(t)
	p := c.piped(t, owner)
	device := p.enrolled(t, admin)
	out, code := p.run(t, "run", acts(1, 1000), "--source", "billing")
	require.Zero(t, code, out)
	p.held(t, device, 1000)

	p.down.Store(true)
	out, code = p.run(t, "run", acts(1001, 1003), "--source", "billing", "--wait", "1s")
	require.Equal(t, 3, code, out)
	require.Contains(t, out, "3 records have no receipt yet")
	p.down.Store(false)
	out, code = p.run(t, "run", "")
	require.Zero(t, code, out)
	p.held(t, device, 1003)

	// A line that is no event is named, and the others are held.
	out, code = p.run(t, "run", acts(1004, 1004)+`{"action":"Not a name"}`+"\n"+`{"act":"x"}`+"\n"+acts(1005, 1005), "--source", "billing")
	require.Equal(t, 3, code, out)
	require.Contains(t, out, "line 3 is no event")
	p.held(t, device, 1005)
}

// The program is killed again and again while it writes and sends. Whoever feeds it goes on behind the last record that is in
// the folder.
func TestSend_KilledInTheMiddle(t *testing.T) {
	s := prepare(t).sending(t)
	c := s.copy(t)
	// A batch that overlaps what is held is compared with the index, so the indexer runs next to the ledger as it always does.
	x := c.index(t)
	c.service.Index = x.rows
	ctx, stop := context.WithCancel(t.Context())
	var reads sync.WaitGroup
	reads.Go(func() {
		for ctx.Err() == nil {
			_ = x.indexer.Sweep(ctx)
			select {
			case <-ctx.Done():
			case <-time.After(200 * time.Millisecond):
			}
		}
	})
	defer func() { stop(); reads.Wait() }()
	owner, _, admin := s.tokens(t)
	p := c.piped(t, owner)
	device := p.enrolled(t, admin)
	const last = 4000
	killed := 0
	for range 25 {
		numbers, _, _ := p.written(t)
		if len(numbers) >= last {
			break
		}
		cmd := p.command(t.Context(), "run", acts(len(numbers)+1, min(last, len(numbers)+400)), "--source", "billing")
		require.NoError(t, cmd.Start())
		time.Sleep(time.Duration(20+rand.IntN(1600)) * time.Millisecond)
		if cmd.Process.Kill() == nil {
			killed++
		}
		_ = cmd.Wait()
	}
	require.Greater(t, killed, 5)
	numbers, _, _ := p.written(t)
	out, code := p.run(t, "run", acts(len(numbers)+1, last), "--source", "billing")
	require.Zero(t, code, out)
	p.held(t, device, last)
	require.Zero(t, c.service.Orphans())
}
