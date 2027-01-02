package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/apitest"
	"github.com/iRavenIO/vor/internal/stamp/stamptest"
)

// vectors is the folder of the fixed files.
const vectors = "../../testdata/format"

type fixed struct {
	SenderKeys []string `json:"sender_keys"`
	VorKeys    []string `json:"vor_keys"`
}

func keys(t *testing.T) (out []string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(vectors, "keys.json"))
	require.NoError(t, err)
	var f fixed
	require.NoError(t, json.Unmarshal(data, &f))
	for _, id := range f.SenderKeys {
		out = append(out, "--sender-key", id)
	}
	for _, id := range f.VorKeys {
		out = append(out, "--vor-key="+id)
	}
	return out
}

// call runs the program and gives its exit code, the lines of its answer and what it said of errors.
func call(args ...string) (int, []string, string) {
	var out, errs bytes.Buffer
	code := run(args, &out, &errs)
	return code, strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n"), errs.String()
}

func last(lines []string) string { return lines[len(lines)-1] }

func file(name string) string { return filepath.Join(vectors, name) }

// copyOf copies the fixed files to a folder of the test, so that it can change them.
func copyOf(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.CopyFS(dir, os.DirFS(vectors)))
	return dir
}

func TestRun(t *testing.T) {
	code, out, errs := call(append([]string{"run", file("run.jsonl"), file("run.vor.jsonl")}, keys(t)...)...)
	require.Equal(t, 0, code, errs)
	require.Equal(t, "proven", last(out))

	code, out, _ = call("run", file("run.jsonl"), file("run.vor.jsonl"))
	require.Equal(t, 1, code)
	require.Equal(t, "fits together, keys not compared", last(out))

	// One byte of a record is another one.
	dir := copyOf(t)
	data, err := os.ReadFile(filepath.Join(dir, "run.jsonl"))
	require.NoError(t, err)
	at := bytes.Index(data, []byte(`"seq":3`))
	require.Positive(t, at)
	data[at+6] = '4'
	require.NoError(t, os.WriteFile(filepath.Join(dir, "run.jsonl"), data, 0o644))
	code, out, _ = call(append([]string{"run", filepath.Join(dir, "run.jsonl"), filepath.Join(dir, "run.vor.jsonl")}, keys(t)...)...)
	require.Equal(t, 1, code)
	require.True(t, strings.HasPrefix(last(out), "fault: "), last(out))
}

func TestLedger(t *testing.T) {
	vor := keys(t)[4:]
	code, out, errs := call(append([]string{"ledger", file("ledger"), "--who", file("who.jsonl")}, vor...)...)
	require.Equal(t, 0, code, errs)
	require.Equal(t, "proven", last(out))
	require.Contains(t, strings.Join(out, "\n"), `by person "Anna Example"`)

	code, out, _ = call("ledger", file("ledger"))
	require.Equal(t, 1, code)
	require.Equal(t, "fits together, keys not compared", last(out))

	// One byte of an entry is another one.
	dir := copyOf(t)
	name := filepath.Join(dir, "ledger", "000000000006.jsonl")
	data, err := os.ReadFile(name)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(name, bytes.Replace(data, []byte(`"kind":"idle"`), []byte(`"kind":"idlf"`), 1), 0o644))
	code, out, _ = call(append([]string{"ledger", filepath.Join(dir, "ledger")}, vor...)...)
	require.Equal(t, 1, code)
	require.Equal(t, "fault: entries, block 6: the entries are not those that the header names", last(out))
}

// header writes the signed header of a block of the fixed ledger into a file of its own.
func header(t *testing.T, dir string, numbers ...int) string {
	t.Helper()
	var out []byte
	for _, n := range numbers {
		data, err := os.ReadFile(file(filepath.Join("ledger", "00000000000"+strconv.Itoa(n)+".jsonl")))
		require.NoError(t, err)
		line, _, _ := bytes.Cut(data, []byte{'\n'})
		out = append(append(out, line...), '\n')
	}
	name := filepath.Join(dir, "headers-"+strconv.Itoa(numbers[0])+"-"+strconv.Itoa(len(numbers)))
	require.NoError(t, os.WriteFile(name, out, 0o644))
	return name
}

func TestHeads(t *testing.T) {
	code, out, errs := call("heads", file("split/a.txt"), file("split/b.txt"))
	require.Equal(t, 1, code, errs)
	require.True(t, strings.HasPrefix(last(out), "fault: split, block 3: "), last(out))
	for _, name := range []string{"split/a.txt", "split/b.txt"} {
		data, err := os.ReadFile(file(name))
		require.NoError(t, err)
		require.Contains(t, out, strings.TrimSpace(string(data)))
	}

	dir := t.TempDir()
	code, out, errs = call("heads", header(t, dir, 2), header(t, dir, 6), "--headers", header(t, dir, 3, 4, 5))
	require.Equal(t, 0, code, errs)
	require.Equal(t, "one chain, signatures not checked", last(out))
	code, out, _ = call("heads", header(t, dir, 2), header(t, dir, 6))
	require.Equal(t, 1, code)
	require.True(t, strings.HasPrefix(last(out), "fault: chain, block 3: "), last(out))
}

func TestWhatCannotBeRead(t *testing.T) {
	long := filepath.Join(t.TempDir(), "long")
	require.NoError(t, os.WriteFile(long, make([]byte, 16<<20+1), 0o644))
	for name, args := range map[string][]string{
		"nothing":             nil,
		"no such command":     {"prove"},
		"one file too few":    {"run", file("run.jsonl")},
		"no such file":        {"run", file("run.jsonl"), file("none")},
		"no such folder":      {"ledger", file("none")},
		"a folder of nothing": {"ledger", file("split")},
		"no such option":      {"ledger", file("ledger"), "--key", "x"},
		"an option alone":     {"ledger", file("ledger"), "--vor-key"},
		"openings twice":      {"ledger", file("ledger"), "--who", file("who.jsonl"), "--who", file("who.jsonl")},
		"no openings":         {"ledger", file("ledger"), "--who", file("keys.json")},
		"a line too long":     {"run", long, file("run.vor.jsonl")},
		"no header":           {"heads", file("keys.json"), file("split/a.txt")},
	} {
		code, _, errs := call(args...)
		require.Equal(t, 2, code, name)
		require.NotEmpty(t, errs, name)
	}
	code, out, _ := call("--help")
	require.Equal(t, 0, code)
	require.Contains(t, strings.Join(out, "\n"), "Apache License, Version 2.0")
}

// stampedLedger writes a ledger of two blocks, the second with a time stamp over the first. It gives its folder, the file
// with the certificate of the authority, the ids of the keys, and the token.
func stampedLedger(t *testing.T) (dir, cert string, vor []string, token []byte) {
	t.Helper()
	text := func(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }
	whole := func(name string, value int64) record.Member { return record.Field(name, record.WholeValue(value)) }
	at := time.Date(2027, 1, 2, 10, 0, 0, 0, time.UTC)
	authority := stamptest.New(t, stamptest.ECDSA, func() time.Time { return at })
	signers := apitest.SignersOf(t, 7)
	var keys []record.Value
	for _, s := range signers {
		keys = append(keys, record.ObjectValue(text("alg", s.Public().Algorithm()), text("key_id", s.Public().ID()),
			text("public_key", base64.StdEncoding.EncodeToString(s.Public().Raw()))))
		vor = append(vor, "--vor-key", s.Public().ID())
	}
	dir = t.TempDir()
	block := func(n int64, prev record.Hash, entry record.Value) record.Hash {
		line, err := entry.Canonical()
		require.NoError(t, err)
		hash := record.HashOf(line)
		body := record.ObjectValue(whole("at", at.UnixMicro()), whole("count", 1), text("entries", record.HashOf(hash[:]).String()), whole("epoch", 1),
			whole("n", n), text("origin", "https://odin.test"), text("prev", prev.String()), text("schema", "vor-receipt/v1"),
			text("senders", record.HashOf([]byte("[]")).String()), text("tenant", "ten_01jabcdefghjkmnpqrstvwxyz0"))
		canonical, err := body.Canonical()
		require.NoError(t, err)
		signed, err := record.Sign(record.PrefixReceipt, body, signers...)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, fmt.Sprintf("%012d.jsonl", n)), []byte(string(signed)+"\n"+string(line)+"\n"), 0o644))
		return record.HashOf(canonical)
	}
	first := block(1, record.Hash{}, record.ObjectValue(text("kind", "epoch"), text("reason", "first"), record.Field("keys", record.ArrayValue(keys...)),
		record.Field("previous", record.ArrayValue()), whole("from", 1)))
	token = authority.Token(t, first[:], nil)
	block(2, first, record.ObjectValue(text("kind", "timestamp"), whole("epoch", 1), whole("n", 1), text("hash", first.String()), text("form", "rfc3161"),
		text("token", base64.StdEncoding.EncodeToString(token)), text("tsa", "sha384:"+record.DigestOf(authority.Cert.Raw).SHA384)))
	cert = filepath.Join(t.TempDir(), "root.pem")
	require.NoError(t, os.WriteFile(cert, []byte(stamptest.PEM(authority.Root)), 0o644))
	return dir, cert, vor, token
}

func TestTimeStamps(t *testing.T) {
	dir, cert, vor, token := stampedLedger(t)
	code, out, errs := call(append([]string{"ledger", dir, "--tsa-cert", cert}, vor...)...)
	require.Equal(t, 0, code, errs)
	require.Equal(t, "proven", last(out))
	require.Contains(t, out, `1 time stamps hold: the blocks up to 1 were there before 2027-01-02 10:00:00 UTC, by "Test time stamps"`)
	code, out, _ = call(append([]string{"ledger", dir}, vor...)...)
	require.Equal(t, 0, code)
	require.Contains(t, out, "time: by the installation's own clock")

	_, other, _, _ := stampedLedger(t)
	code, out, _ = call(append([]string{"ledger", dir, "--tsa-cert", other}, vor...)...)
	require.Equal(t, 1, code)
	require.Contains(t, last(out), "fault: stamp, block 2")
	code, _, _ = call(append([]string{"ledger", dir, "--tsa-cert", other, "--tsa-cert", cert}, vor...)...)
	require.Equal(t, 0, code)
	code, _, errs = call("run", file("run.jsonl"), file("run.vor.jsonl"), "--tsa-cert", file("keys.json"))
	require.Equal(t, 2, code, errs)
	code, out, _ = call("run", file("run.jsonl"), file("run.vor.jsonl"), "--tsa-cert", cert)
	require.Equal(t, 1, code)
	require.Contains(t, out, "time: by the installation's own clock")

	// The stamp as files, for another program.
	t.Chdir(t.TempDir())
	code, out, errs = call("stamp", dir, "1")
	require.Equal(t, 0, code, errs)
	require.Equal(t, []string{"000000000001.tst", "000000000001.sha384", "written, not checked"}, out)
	written, err := os.ReadFile(out[0])
	require.NoError(t, err)
	require.Equal(t, token, written)
	digest, err := os.ReadFile(out[1])
	require.NoError(t, err)
	require.Regexp(t, "^[0-9a-f]{96}\n$", string(digest))
	if openssl, err := exec.LookPath("openssl"); err == nil {
		said, err := exec.Command(openssl, "ts", "-verify", "-digest", strings.TrimSpace(string(digest)), "-in", out[0], "-token_in", "-CAfile", cert,
			"-attime", "1798884000").CombinedOutput()
		require.NoError(t, err, string(said))
	}
	for _, args := range [][]string{{dir, "1"}, {dir, "2"}, {dir, "none"}, {dir}} {
		code, _, errs = call(append([]string{"stamp"}, args...)...)
		require.Equal(t, 2, code, args)
		require.NotEmpty(t, errs)
	}
}

// The program must run where there is no Odin: it takes the standard library, the log's own package and the checks.
func TestImports_NothingOfOdin(t *testing.T) {
	allowed := []string{"github.com/iRavenIO/aviary/go/record", "github.com/iRavenIO/vor/internal/verify",
		"github.com/iRavenIO/vor/internal/stamp", "github.com/iRavenIO/vor/internal/event"}
	direct := exec.Command("go", "list", "-f", `{{join .Imports "\n"}}`, ".", "../../internal/verify", "../../internal/stamp", "../../internal/event")
	direct.Env = append(os.Environ(), "GOWORK=off")
	named, err := direct.CombinedOutput()
	require.NoError(t, err, string(named))
	require.Contains(t, string(named), "github.com/iRavenIO/aviary/go/record")
	for _, path := range strings.Fields(string(named)) {
		if first, _, _ := strings.Cut(path, "/"); strings.Contains(first, ".") {
			require.Contains(t, allowed, path)
		}
	}
	// And nothing of Odin comes in behind them.
	list := exec.Command("go", "list", "-deps", ".")
	list.Env = append(os.Environ(), "GOWORK=off")
	out, err := list.CombinedOutput()
	require.NoError(t, err, string(out))
	require.Contains(t, string(out), "github.com/iRavenIO/vor/internal/verify")
	for _, path := range strings.Fields(string(out)) {
		require.False(t, strings.HasPrefix(path, "github.com/iRavenIO/odin"), path)
	}
}

// --of and --part say of which run the journal is, so they need one.
func TestRun_AJournalIsNamed(t *testing.T) {
	for _, args := range [][]string{{"--of", "run_a"}, {"--part", "1"}, {"--journal", "j", "--part", "0"}, {"--journal", "a", "--journal", "b"}} {
		code, out, errs := call(append([]string{"run", "a.jsonl", "a.vor.jsonl"}, args...)...)
		require.Equal(t, 2, code, args)
		require.Equal(t, []string{""}, out)
		require.NotEmpty(t, errs)
	}
}
