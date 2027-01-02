package query

import (
	"testing"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/stretchr/testify/require"
)

// The list says what the signed blocks say, whatever the numbers of a row are.
func TestClasses(t *testing.T) {
	w := newWorld(t)
	status, answer, _ := w.get(w.admin, "/vor/v1/retention")
	require.Equal(t, 200, status)
	require.Equal(t, map[string]any{"classes": []any{map[string]any{"class": "acts", "min_days": 365.0, "built_in": true},
		map[string]any{"class": "default", "min_days": 0.0}}}, answer)

	add := func(least, from int64) {
		e, err := ledger.NewEntry(record.ObjectValue(record.Field("kind", record.TextValue("retention")), record.Field("class", record.TextValue("long")),
			record.Field("min_days", record.WholeValue(least)), record.Field("ground", record.TextValue("law")), record.Field("from", record.WholeValue(from)),
			record.Field("by", record.ObjectValue(record.Field("ref", record.TextValue("vp_ben"))))))
		require.NoError(t, err)
		n := int64(len(w.h.blocks) + 1)
		w.h.blocks = append(w.h.blocks, &ledger.Block{Header: ledger.Header{N: n, At: at}, Entries: []ledger.Entry{e}})
		w.h.classes = append(w.h.classes, domain.ClassChange{Class: "long", MinDays: 1, Ground: "policy", From: 1, Block: n})
	}
	add(400, at-1)
	add(500, at+1)
	_, answer, _ = w.get(w.admin, "/vor/v1/retention")
	require.Equal(t, []any{map[string]any{"class": "acts", "min_days": 400.0, "built_in": true}, map[string]any{"class": "default", "min_days": 0.0},
		map[string]any{"class": "long", "min_days": 400.0, "ground": "law", "from": stamp(at - 1), "block": 6.0, "by": "vp_ben",
			"pending": map[string]any{"min_days": 500.0, "ground": "law", "from": stamp(at + 1), "block": 7.0, "by": "vp_ben"}}}, answer["classes"])

	status, _, code := w.get(w.guest, "/vor/v1/retention")
	require.Equal(t, [2]any{403, "forbidden"}, [2]any{status, code})
	w.h.classes[0].Block = 1
	status, _, code = w.get(w.admin, "/vor/v1/retention")
	require.Equal(t, [2]any{503, "store_unavailable"}, [2]any{status, code})
}
