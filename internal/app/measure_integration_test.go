//go:build integration && measure

package app

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/sha512"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/apitest"
)

// table is a table of the page that the measurement writes.
type table struct {
	title, note string
	head        []string
	rows        [][]string
}

func (m table) String() string {
	out := "## " + m.title + "\n\n" + m.note + "\n\n| " + strings.Join(m.head, " | ") + " |\n|" + strings.Repeat("---|", len(m.head)) + "\n"
	for _, row := range m.rows {
		out += "| " + strings.Join(row, " | ") + " |\n"
	}
	return out + "\n"
}

// spread gives the middle and the longest of some times.
func spread(took []time.Duration) (middle, longest string) {
	slices.Sort(took)
	return said(took[len(took)/2]), said(took[len(took)-1])
}

func said(d time.Duration) string {
	switch {
	case d < time.Millisecond:
		return fmt.Sprintf("%.0f µs", float64(d.Nanoseconds())/1e3)
	case d < 10*time.Second:
		return fmt.Sprintf("%.1f ms", float64(d.Microseconds())/1e3)
	}
	return fmt.Sprintf("%.1f s", d.Seconds())
}

// counted writes a number with a comma after each three digits.
func counted(n int64) string {
	out := fmt.Sprint(n)
	for i := len(out) - 3; i > 0; i -= 3 {
		out = out[:i] + "," + out[i:]
	}
	return out
}

// TestMeasure measures the real programs on the development stack and writes the tables into the file VOR_MEASURED.
func TestMeasure(t *testing.T) {
	p := prepared(t, "vor-measure")
	tables := []table{signatures(t), p.batches(t)}
	tables = append(tables, p.size(t)...)
	var page strings.Builder
	for _, one := range tables {
		page.WriteString(one.String())
	}
	require.NoError(t, os.WriteFile(os.Getenv("VOR_MEASURED"), []byte(page.String()), 0o600))
	fmt.Println("measured")
}

// signatures takes the time of the two kinds of signature, over as many bytes as the header of a block has.
func signatures(t *testing.T) table {
	const times = 500
	message := make([]byte, 700)
	out := table{title: "One signature", note: fmt.Sprintf("In memory, over %d bytes. Each was made %d times.", len(message), times),
		head: []string{"Kind", "Sign, middle", "Sign, longest", "Verify, middle", "Verify, longest"}}
	for _, s := range apitest.SignersOf(t, 1) {
		var sign, verify []time.Duration
		for i := range times {
			message[0], message[1] = byte(i), byte(i>>8)
			begun := time.Now()
			signature, err := s.Sign(message)
			sign = append(sign, time.Since(begun))
			require.NoError(t, err)
			begun = time.Now()
			ok := verifies(t, s.Public(), message, signature)
			verify = append(verify, time.Since(begun))
			require.True(t, ok)
		}
		a, b := spread(sign)
		c, d := spread(verify)
		out.rows = append(out.rows, []string{"`" + s.Public().Algorithm() + "`", a, b, c, d})
	}
	return out
}

// verifies checks one signature alone, with the calls that the package of the log makes. That package only checks both.
func verifies(t *testing.T, key record.PublicKey, message, signature []byte) bool {
	t.Helper()
	if key.Algorithm() == record.AlgMLDSA87 {
		public, err := mldsa.NewPublicKey(mldsa.MLDSA87(), key.Raw())
		require.NoError(t, err)
		return mldsa.Verify(public, message, signature, nil) == nil
	}
	public, err := ecdsa.ParseUncompressedPublicKey(elliptic.P384(), append([]byte{4}, key.Raw()...))
	require.NoError(t, err)
	digest := sha512.Sum384(message)
	return ecdsa.VerifyASN1(public, digest[:], signature)
}

// gathers starts ingest with a value of vor.ledger.block_ms.
func (p *programs) gathers(t *testing.T, ms int) *sendingCopy {
	t.Helper()
	values := p.values(t)
	values["vor.ledger.block_ms"] = map[string]any{"value": ms, "version": 1}
	keepEntry(t, p.stack.Cache(), cache.Key("odin", "settings", "vor"), map[string]any{"v": 1, "values": values})
	// It is ready once it can take a batch.
	return p.start(t, ingest, "service.ready")
}

// batches takes the time of a batch from the request to the receipt.
func (p *programs) batches(whole *testing.T) table {
	const times = 11
	out := table{title: "One batch, from the request to the receipt",
		note: fmt.Sprintf("One sender sends one batch after the other, each with one seal. Each row is %d batches.", times),
		head: []string{"`vor.ledger.block_ms`", "Records", "Bytes of the batch", "Middle", "Longest"}}
	var d *apitest.Sender
	user := ids.New("usr")
	for _, ms := range []int{200, 1000, 0} {
		held := whole.Run(fmt.Sprint(ms), func(t *testing.T) {
			c := p.gathers(t, ms)
			owner, admin := p.issuer.Token(t, map[string]any{"sub": user}), p.issuer.Token(t, map[string]any{"role": "admin"})
			if d == nil {
				// The log of the sender stays open for the other values.
				d = c.device(whole, owner, admin, deviceOne, 1)
			}
			for _, records := range []int{50, 500, 5000} {
				run, last := d.NewRun(t), int64(1)
				// The start of the run goes first, so that every batch has the same number of records.
				d.Add(t, run, 1)
				last = d.Seal(t, run)
				status, answer, _ := c.post(t, owner, d.Batch(t, run, 1, last))
				require.Equal(t, 200, status, answer)
				var took []time.Duration
				var size int
				for range times {
					d.AddMany(t, run, records-1)
					first := last + 1
					last = d.Seal(t, run)
					body := d.Batch(t, run, first, last)
					size = len(body)
					begun := time.Now()
					status, answer, _ := c.post(t, owner, body)
					took = append(took, time.Since(begun))
					require.Equal(t, 200, status, answer)
				}
				middle, longest := spread(took)
				out.rows = append(out.rows, []string{fmt.Sprint(ms), counted(int64(records)), counted(int64(size)), middle, longest})
			}
		})
		require.True(whole, held)
	}
	return out
}

// size takes the bytes and the rows that 100,000 more records need, and the time to build the index again.
func (p *programs) size(t *testing.T) []table {
	const whole, each = 100_000, 5_000
	c, read := p.gathers(t, 1000), p.start(t, query, "service.ready")
	owner, admin := p.issuer.Token(t, map[string]any{"role": "owner"}), p.issuer.Token(t, map[string]any{"role": "admin"})
	d := c.device(t, owner, admin, deviceTwo, 21)
	database := p.stack.Name().Database(product)
	trace := p.stack.ClickHouse("default")
	rows := func() map[string]int64 {
		t.Helper()
		out := map[string]int64{}
		for _, name := range []string{"records", "segments", "streams", "access", "ledger"} {
			found, err := trace.Strings(t.Context(), "SELECT toString(count()), '' FROM "+database+"."+name+" FINAL")
			require.NoError(t, err)
			require.Len(t, found, 1)
			out[name], err = strconv.ParseInt(found[0][0], 10, 64)
			require.NoError(t, err)
		}
		return out
	}
	objects := func() (number, bytes map[string]int64) {
		t.Helper()
		number, bytes = map[string]int64{}, map[string]int64{}
		for key, data := range p.stored(t) {
			folder, _, _ := strings.Cut(key, "/")
			number[folder]++
			bytes[folder] += int64(len(data))
		}
		return number, bytes
	}
	settled := func(stream string, last int64) {
		t.Helper()
		until(t, func() bool {
			status, answer := read.call(t, "GET", stream+"/records?from_seq="+fmt.Sprint(last), admin, nil)
			records, _ := answer["records"].([]any)
			return status == 200 && len(records) == 1
		})
	}
	status, answer := read.call(t, "GET", "/vor/v1/senders?state=active", admin, nil)
	require.Equal(t, 200, status, answer)
	var id string
	for _, one := range answer["senders"].([]any) {
		if is := one.(map[string]any); is["device_id"] == deviceTwo {
			id = is["id"].(string)
		}
	}
	rowsBefore := rows()
	numberBefore, bytesBefore := objects()
	run, last, sent := d.NewRun(t), int64(0), int64(0)
	stream := "/vor/v1/senders/" + id + "/streams/" + run
	for last < whole {
		// The seal is a record too, and the first batch has the start of the run.
		n := each - 1
		if last == 0 {
			n--
		}
		d.AddMany(t, run, n)
		first := last + 1
		last = d.Seal(t, run)
		body := d.Batch(t, run, first, last)
		sent += int64(len(body))
		status, answer, _ := c.post(t, owner, body)
		require.Equal(t, 200, status, answer)
	}
	require.EqualValues(t, whole, last)
	settled(stream, last)
	rowsAfter := rows()
	number, bytes := objects()

	store := table{title: "100,000 records in the store", note: fmt.Sprintf("One run in %d batches of %s records. The batches had %s bytes together.", whole/each, counted(each), counted(sent)),
		head: []string{"Objects", "Number", "Bytes", "Bytes for each record"}}
	for _, of := range [][2]string{{"seg", "Segments"}, {"key", "Data keys"}, {"ledger", "Blocks of the ledger"}} {
		more := bytes[of[0]] - bytesBefore[of[0]]
		store.rows = append(store.rows, []string{of[1], counted(number[of[0]] - numberBefore[of[0]]), counted(more), fmt.Sprintf("%.1f", float64(more)/whole)})
	}
	for folder := range number {
		require.Contains(t, []string{"seg", "key", "ledger", "who"}, folder, "the table names every folder")
	}
	index := table{title: "100,000 records in the index", note: "Rows that the same run added.", head: []string{"Table", "Rows"}}
	for _, name := range []string{"records", "segments", "streams", "ledger"} {
		index.rows = append(index.rows, []string{"`" + name + "`", counted(rowsAfter[name] - rowsBefore[name])})
	}

	begun := time.Now()
	cmd := exec.CommandContext(t.Context(), p.program, "reindex")
	cmd.Env = p.env
	told, err := cmd.CombinedOutput()
	took := time.Since(begun)
	require.NoError(t, err, string(told))
	settled(stream, last)
	again := table{title: "Building the index again", note: "`vor reindex`, from its start to its end. The index had the records of the batches above too.",
		head: []string{"Records", "Blocks", "Time"}, rows: [][]string{{counted(rowsAfter["records"]), counted(number["ledger"]), said(took)}}}
	return []table{store, index, again}
}
