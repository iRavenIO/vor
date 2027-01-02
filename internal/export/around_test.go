package export

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/ledger"
)

// shownOf makes the evidence of a run in a ledger of this many blocks, and gives the numbers of the blocks that it shows
// with the kinds of the entries shown. The receipts of the run are in these blocks, and stamps gives by the block of each
// time stamp the block that it is over. The index has seen the blocks up to reached.
func shownOf(t *testing.T, blocks, reached int64, receipts []int64, stamps map[int64]int64) (numbers []int64, kinds map[int64][]string) {
	t.Helper()
	w, s := newService(t)
	run := w.held.Run.RunID
	w.blocks, w.about, w.reached = nil, []int64{1}, reached
	for n := int64(1); n <= blocks; n++ {
		b := &ledger.Block{Header: ledger.Header{N: n}, Signed: fmt.Append(nil, n), Entries: []ledger.Entry{entry(t, text("kind", "idle"))}}
		if n == 1 {
			b.Entries = []ledger.Entry{entry(t, text("kind", "epoch"))}
		}
		for _, r := range receipts {
			if r == n {
				b.Entries = append(b.Entries, entry(t, text("kind", "segment"), text("device_id", device), text("stream", run)))
				if n <= reached {
					w.about = append(w.about, n)
				}
			}
		}
		if over, ok := stamps[n]; ok {
			b.Entries = append(b.Entries, entry(t, text("kind", "timestamp"), record.Field("n", record.WholeValue(over))))
		}
		w.blocks = append(w.blocks, b)
	}
	read, head, err := s.about(t.Context(), device, run, nil)
	require.NoError(t, err)
	all, around, err := s.around(t.Context(), device, run, read)
	require.NoError(t, err)
	var out bytes.Buffer
	require.NoError(t, Evidence(&out, About{Device: device, Stream: run, Around: around}, all, head))
	lines := bytes.Split(bytes.TrimSpace(out.Bytes()), []byte{'\n'})
	kinds = map[int64][]string{}
	for _, line := range lines[1 : len(lines)-1] {
		var is struct {
			Header  []byte   `json:"header"`
			Hashes  []string `json:"entry_hashes"`
			Entries []string `json:"entries"`
		}
		require.NoError(t, json.Unmarshal(line, &is))
		var n int64
		_, err := fmt.Sscan(string(is.Header), &n)
		require.NoError(t, err)
		require.Len(t, is.Hashes, len(w.blocks[n-1].Entries))
		require.NotNil(t, is.Entries)
		numbers, kinds[n] = append(numbers, n), nil
		for _, e := range is.Entries {
			v, err := record.Read([]byte(e))
			require.NoError(t, err)
			kind, _ := v.Get("kind").Text()
			kinds[n] = append(kinds[n], kind)
		}
	}
	require.JSONEq(t, `{"head":"`+base64.StdEncoding.EncodeToString(fmt.Append(nil, blocks))+`"}`, string(lines[len(lines)-1]))
	return numbers, kinds
}

func TestAround(t *testing.T) {
	// The stamp in 9 was asked for before the last receipt was written, so it does not reach over it. Nothing after 11 is needed.
	stamps := map[int64]int64{2: 1, 4: 3, 7: 5, 9: 7, 11: 10, 13: 12}
	for name, reached := range map[string]int64{"all in the index": 14, "the index is behind": 7, "the index knows one block": 1} {
		numbers, kinds := shownOf(t, 14, reached, []int64{6, 8}, stamps)
		require.Equal(t, []int64{1, 4, 5, 6, 7, 8, 9, 10, 11}, numbers, name)
		require.Equal(t, map[int64][]string{1: {"epoch"}, 4: {"timestamp"}, 5: nil, 6: {"segment"}, 7: {"timestamp"}, 8: {"segment"},
			9: {"timestamp"}, 10: nil, 11: {"timestamp"}}, kinds, name)
	}
	numbers, _ := shownOf(t, 14, 14, []int64{6, 8}, map[int64]int64{4: 3})
	require.Equal(t, []int64{1, 4, 5, 6, 7, 8}, numbers, "no stamp after it")
	numbers, _ = shownOf(t, 14, 14, []int64{6, 8}, map[int64]int64{10: 9})
	require.Equal(t, []int64{1, 6, 7, 8, 9, 10}, numbers, "no stamp before it")
	for _, none := range []map[int64]int64{nil, {7: 5}} {
		numbers, kinds := shownOf(t, 14, 14, []int64{6, 8}, none)
		require.Equal(t, []int64{1, 6, 8}, numbers, "nothing outside the run to join")
		require.Equal(t, []string{"segment"}, kinds[6])
	}
}

func TestAround_TooManyBlocks(t *testing.T) {
	numbers, _ := shownOf(t, mostAround+1, mostAround+1, []int64{5}, map[int64]int64{2: 1, mostAround + 1: 9})
	require.Len(t, numbers, mostAround+1, "the first, and those that are not too many")
	numbers, kinds := shownOf(t, mostAround+2, mostAround+2, []int64{5}, map[int64]int64{2: 1, mostAround + 2: 9})
	require.Equal(t, []int64{1, 2, 5, mostAround + 2}, numbers)
	require.Equal(t, []string{"timestamp"}, kinds[2])
}
