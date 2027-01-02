package send

import (
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A program that is no service of Odin takes this package without anything of Odin.
func TestSend_ImportsNothingOfOdin(t *testing.T) {
	out, err := exec.CommandContext(t.Context(), "go", "list", "-deps", ".").Output()
	require.NoError(t, err)
	require.Contains(t, string(out), "github.com/iRavenIO/aviary/go/record")
	for _, name := range strings.Fields(string(out)) {
		require.False(t, strings.HasPrefix(name, "github.com/iRavenIO/odin"), name)
	}
}
