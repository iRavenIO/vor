package app

import (
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/stretchr/testify/require"
)

// Programs are generated from openapi.yaml, and the name of an operation is the name of a function in their code. So each
// operation has one, and testdata/operation_names.txt keeps the names that were given.
func TestOpenAPI_NamesOfOperations(t *testing.T) {
	doc, err := openapi3.NewLoader().LoadFromFile("../../openapi.yaml")
	require.NoError(t, err)
	file, err := os.ReadFile("../../testdata/operation_names.txt")
	require.NoError(t, err)
	lines := strings.Split(strings.TrimSuffix(string(file), "\n"), "\n")
	require.True(t, slices.IsSorted(lines), "testdata/operation_names.txt is not sorted")
	kept := map[string]string{}
	for _, line := range lines {
		at := strings.LastIndex(line, " ")
		require.Positive(t, at, "the line %q has no name", line)
		kept[line[:at]] = line[at+1:]
	}

	form, seen := regexp.MustCompile(`^[a-z][A-Za-z0-9]{2,63}$`), map[string]string{}
	for path, item := range doc.Paths.Map() {
		for method, op := range item.Operations() {
			what, name := strings.ToUpper(method)+" "+path, op.OperationID
			if !form.MatchString(name) {
				t.Errorf("%s: the operationId %q is missing or does not match %s", what, name, form)
				continue
			}
			if other := seen[name]; other != "" {
				t.Errorf("%s and %s have the same operationId %s", what, other, name)
			}
			seen[name] = what
			switch was, ok := kept[what]; {
			case !ok:
				t.Errorf("testdata/operation_names.txt lacks a new operation. Add the line: %s %s", what, name)
			case was != name:
				t.Errorf("%s was released as %s and is now %s. Never change a name: callers have it in their code", what, was, name)
			}
			delete(kept, what)
		}
	}
	for _, what := range slices.Sorted(maps.Keys(kept)) {
		t.Errorf("openapi.yaml has no longer %s, which was released as %s", what, kept[what])
	}
}
