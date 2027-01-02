package ledger

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/vor/internal/verify"
)

// The program that checks a copy without Odin reads the blocks with code of its own. Here it reads what this package
// wrote.
func TestVerify_ReadsTheBlocksThatTheLedgerWrites(t *testing.T) {
	w := newWorld(t)
	l := run(t, New(w.options()))
	for _, end := range []string{"1", "2", "3"} {
		_, err := l.Append(context.Background(), note(end))
		require.NoError(t, err)
	}
	var files [][]byte
	for n := int64(1); w.store.at(Key(n)) != nil; n++ {
		files = append(files, w.store.at(Key(n)))
	}
	require.GreaterOrEqual(t, len(files), 2)
	var ids []string
	for _, s := range w.sign {
		ids = append(ids, s.Public().ID())
	}

	r, err := verify.CheckLedger(files, ids, nil)
	require.NoError(t, err)
	require.Equal(t, verify.Proven, r.State, r.Verdict())
	require.Contains(t, r.Said, "ledger of https://odin.test, tenant tnt_one")
	require.Contains(t, r.Said, `entries of the kind "note", which this version does not know: 3`)

	r, err = verify.CheckLedger(files, nil, nil)
	require.NoError(t, err)
	require.Equal(t, verify.FitsTogether, r.State)

	// One letter of an entry is another one.
	last := len(files) - 1
	files[last] = bytes.Replace(files[last], []byte(`"kind":"note"`), []byte(`"kind":"nota"`), 1)
	r, err = verify.CheckLedger(files, ids, nil)
	require.NoError(t, err)
	require.Equal(t, verify.Fault, r.State)
	require.Equal(t, verify.FaultEntries, r.Fault.Kind)
}
