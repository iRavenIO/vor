package query

import (
	"testing"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/stretchr/testify/require"
)

// The list says what the signed blocks say, and a row that names another entry is not shown.
func TestHolds(t *testing.T) {
	w := newWorld(t)
	add := func(members ...string) int64 {
		fields := []record.Member{record.Field("by", record.ObjectValue(record.Field("kind", record.TextValue("user")), record.Field("ref", record.TextValue("vp_ben"))))}
		for i := 0; i < len(members); i += 2 {
			fields = append(fields, record.Field(members[i], record.TextValue(members[i+1])))
		}
		e, err := ledger.NewEntry(record.ObjectValue(fields...))
		require.NoError(t, err)
		n := int64(len(w.h.blocks) + 1)
		w.h.blocks = append(w.h.blocks, &ledger.Block{Header: ledger.Header{N: n, At: at}, Entries: []ledger.Entry{e}})
		return n
	}
	one := add("kind", "hold", "id", "vh_1", "scope", "stream", "device_id", deviceOne, "stream", run, "note", "vnt_1")
	two := add("kind", "hold", "id", "vh_2", "scope", "person", "ref", "vp_anna", "note", "vnt_2")
	end := add("kind", "release", "hold", "vh_1", "note", "vnt_3")
	w.h.holds = []domain.Hold{{ID: "vh_1", Block: one, Released: domain.Release{Hold: "vh_1", Block: end}}, {ID: "vh_2", Block: two}}

	status, answer, _ := w.get(w.admin, "/vor/v1/holds")
	require.Equal(t, 200, status)
	first := map[string]any{"id": "vh_1", "scope": "stream", "state": "released", "device_id": deviceOne, "stream": run, "note": "vnt_1", "by": "vp_ben",
		"block": float64(one), "at": stamp(at), "released_block": float64(end), "released_at": stamp(at), "released_by": "vp_ben", "released_note": "vnt_3"}
	second := map[string]any{"id": "vh_2", "scope": "person", "state": "stands", "ref": "vp_anna", "note": "vnt_2", "by": "vp_ben", "block": float64(two), "at": stamp(at)}
	require.Equal(t, map[string]any{"holds": []any{first, second}}, answer)

	_, answer, _ = w.get(w.admin, "/vor/v1/holds?state=stands")
	require.Equal(t, []any{second}, answer["holds"])
	_, answer, _ = w.get(w.admin, "/vor/v1/holds?limit=1")
	require.Equal(t, []any{first}, answer["holds"])
	_, answer, _ = w.get(w.admin, "/vor/v1/holds?limit=1&cursor="+answer["next_cursor"].(string))
	require.Equal(t, map[string]any{"holds": []any{second}}, answer)

	for path, want := range map[string][2]any{"?state=released": {400, "invalid_request"}, "?scope=stream": {400, "invalid_request"}} {
		status, _, code := w.get(w.admin, "/vor/v1/holds"+path)
		require.Equal(t, want, [2]any{status, code}, path)
	}
	status, _, code := w.get(w.guest, "/vor/v1/holds")
	require.Equal(t, [2]any{403, "forbidden"}, [2]any{status, code})

	w.h.holds[1].Block = one
	status, answer, code = w.get(w.admin, "/vor/v1/holds")
	require.Equal(t, [2]any{503, "store_unavailable"}, [2]any{status, code}, answer)
	w.h.noTables = true
	status, _, code = w.get(w.admin, "/vor/v1/holds")
	require.Equal(t, [2]any{503, "store_unavailable"}, [2]any{status, code})
}
