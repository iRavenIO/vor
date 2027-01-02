package query

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

// reviewed is the table of the reviews, in memory.
type reviewed struct{ h *held }

func (r reviewed) List(_ context.Context, asked domain.ReviewsAsked) ([]domain.Review, error) {
	if r.h.noTables {
		return nil, errAway
	}
	var out []domain.Review
	for _, is := range r.h.reviews {
		if is.Block > asked.Block && len(out) < asked.Limit {
			out = append(out, is)
		}
	}
	return out, nil
}

func (r reviewed) Covering(_ context.Context, device, stream string, from, to int64) ([][2]int64, error) {
	r.h.covered = [4]any{device, stream, from, to}
	return r.h.covering, nil
}

func TestUncovered(t *testing.T) {
	for name, of := range map[string]struct{ covered, want [][2]int64 }{
		"nothing":          {nil, [][2]int64{{10, 20}}},
		"all":              {[][2]int64{{5, 30}}, nil},
		"to the edges":     {[][2]int64{{10, 20}}, nil},
		"a gap":            {[][2]int64{{5, 12}, {15, 25}}, [][2]int64{{12, 15}}},
		"both ends":        {[][2]int64{{12, 15}}, [][2]int64{{10, 12}, {15, 20}}},
		"one in another":   {[][2]int64{{10, 18}, {11, 12}}, [][2]int64{{18, 20}}},
		"one next to one":  {[][2]int64{{10, 15}, {15, 20}}, nil},
		"one that is late": {[][2]int64{{25, 30}}, [][2]int64{{10, 20}}},
	} {
		require.Equal(t, of.want, domain.Uncovered(of.covered, 10, 20), name)
	}
}

func TestReviews(t *testing.T) {
	w := newWorld(t)
	other, note := ids.New("vp"), ids.New("vnt")
	add := func(is domain.Review, by ...record.Member) {
		n := int64(len(w.h.blocks) + 1)
		members := []record.Member{record.Field("scope", record.TextValue(is.Scope)), record.Field("from", record.WholeValue(at)),
			record.Field("to", record.WholeValue(at+1_000_000)), record.Field("result", record.TextValue("clean")),
			record.Field("note", record.TextValue(note)), record.Field("by", record.ObjectValue(by...))}
		w.h.blocks = append(w.h.blocks, &ledger.Block{Header: ledger.Header{N: n, At: at},
			Entries: []ledger.Entry{{Kind: ledger.KindReview, Value: record.ObjectValue(members...)}}})
		is.Block = n
		w.h.reviews = append(w.h.reviews, is)
	}
	ref := func(name, id string) record.Member { return record.Field(name, record.TextValue(id)) }
	anna := domain.Review{Scope: domain.ReviewSender, Device: deviceOne, Sender: w.anna.ID, Owner: w.anna.Owner}
	add(anna, ref("ref", w.anna.Owner))
	add(anna, ref("ref", other))
	add(anna, ref("ref", other), ref("for", w.anna.Owner))
	add(domain.Review{Scope: domain.ReviewTenant}, ref("ref", w.anna.Owner))

	status, answer, _ := w.get(w.reader, "/vor/v1/reviews")
	require.Equal(t, 200, status)
	require.NotContains(t, answer, "gaps", "no period was asked")
	list := answer["reviews"].([]any)
	require.Equal(t, map[string]any{"block": 6.0, "at": stamp(at), "scope": "sender", "sender": w.anna.ID, "from": stamp(at), "to": stamp(at + 1_000_000),
		"result": "clean", "note": note, "by": w.anna.Owner, "own": true}, list[0])
	require.Equal(t, []any{true, false, true, nil}, []any{list[0].(map[string]any)["own"], list[1].(map[string]any)["own"],
		list[2].(map[string]any)["own"], list[3].(map[string]any)["own"]})

	from := time.UnixMicro(at).UTC()
	w.h.covering = [][2]int64{{at, at + 1_000_000}}
	period := "from=" + from.Format(time.RFC3339) + "&to=" + from.Add(time.Minute).Format(time.RFC3339)
	status, answer, _ = w.get(w.reader, "/vor/v1/reviews?limit=3&sender="+w.anna.ID+"&stream="+run+"&"+period)
	require.Equal(t, 200, status)
	require.Len(t, answer["reviews"], 3)
	require.Equal(t, []any{map[string]any{"from": stamp(at + 1_000_000), "to": stamp(at + 60_000_000)}}, answer["gaps"])
	require.Equal(t, [4]any{deviceOne, run, at, at + 60_000_000}, w.h.covered)
	_, answer, _ = w.get(w.reader, "/vor/v1/reviews?cursor="+answer["next_cursor"].(string))
	require.Len(t, answer["reviews"], 1)

	for query, field := range map[string]string{"sender=x": "sender", "stream=" + run: "sender", "from=x": "from", "to=x": "to", "cursor=abc": "cursor"} {
		status, answer, code := w.get(w.reader, "/vor/v1/reviews?"+query)
		require.Equal(t, [3]any{400, "invalid_request", field}, [3]any{status, code, answer["field"]}, query)
	}
	status, _, _ = w.get(w.guest, "/vor/v1/reviews")
	require.Equal(t, 403, status)
	w.h.blocks[5].Entries[0].Kind = ledger.KindHold
	status, _, code := w.get(w.reader, "/vor/v1/reviews")
	require.Equal(t, [2]any{503, "store_unavailable"}, [2]any{status, code}, "a row that names another entry")
}
