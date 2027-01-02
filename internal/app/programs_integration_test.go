//go:build integration && (proof || measure)

package app

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// programs runs the real programs, which a script built into a folder.
type programs struct {
	*sending
	bin string
}

// prepared prepares a stack for the real programs in the folder that the environment names, with tokens that they take.
func prepared(t *testing.T, program string) *programs {
	t.Helper()
	bin, err := filepath.Abs(os.Getenv("VOR_BIN"))
	require.NoError(t, err)
	s := prepare(t)
	s.program = filepath.Join(bin, program)
	p := &programs{sending: s.sending(t), bin: bin}
	p.issuer.Tenant = s.stack.Tenant
	// The last of two equal names counts.
	s.env = append(s.env, "ODIN_BASE_URL="+p.issuer.Base)
	return p
}

// start runs a service until the end of the test and comes back once its log has every one of these events.
func (p *programs) start(t *testing.T, service string, events ...string) *sendingCopy {
	t.Helper()
	public := freeAddress(t)
	cmd := exec.Command(p.program, service)
	cmd.Env = append(slices.Clone(p.env), "ODIN_HTTP_ADDR="+public, "ODIN_INTERNAL_ADDR="+freeAddress(t))
	pipe, err := cmd.StdoutPipe()
	require.NoError(t, err)
	cmd.Stderr = os.Stderr
	require.NoError(t, cmd.Start())
	lines := bufio.NewScanner(pipe)
	lines.Buffer(nil, 1<<20)
	var said []string
	for len(events) > 0 {
		require.True(t, lines.Scan(), "%s ended: %s", service, strings.Join(said, "\n"))
		said = append(said, lines.Text())
		events = slices.DeleteFunc(events, func(e string) bool { return strings.Contains(lines.Text(), `"`+e+`"`) })
	}
	var rest sync.WaitGroup
	rest.Go(func() {
		for lines.Scan() {
			said = append(said, lines.Text())
		}
	})
	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		rest.Wait()
		_ = cmd.Wait()
		if t.Failed() {
			fmt.Printf("the end of the log of %s:\n%s\n", service, strings.Join(said[max(0, len(said)-40):], "\n"))
		}
	})
	return &sendingCopy{sending: p.sending, url: "http://" + public}
}

// until asks again and again until it is so. Only the time of the whole program ends it.
func until(t *testing.T, so func() bool) {
	t.Helper()
	for !so() {
		select {
		case <-t.Context().Done():
			t.Fatal("the test was ended")
		case <-time.After(200 * time.Millisecond):
		}
	}
}
