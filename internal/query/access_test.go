package query

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

// A read of content is noted once, with who reads and which records, and a list without content is not.
func TestTrace_ContentIsNotedAndAListIsNot(t *testing.T) {
	w := newWorld(t)
	records := "/vor/v1/senders/" + w.anna.ID + "/streams/" + run + "/records"
	for _, path := range append(w.routes(), records+"?content=false", records+"?content=true&from_seq=6") {
		status, _, code := w.get(w.admin, path)
		require.Equal(t, 200, status, "%s %s", path, code)
	}
	require.Empty(t, w.h.notes)

	status, _, _ := w.get(w.admin, records+"?content=true&from_seq=2&limit=3")
	require.Equal(t, 200, status)
	require.Len(t, w.h.notes, 1)
	note := w.h.notes[0]
	require.Equal(t, domain.AccessNote{V: domain.NoteForm, ID: note.ID, What: domain.AccessContent, Device: deviceOne, Stream: run, From: 2, To: 4,
		By: note.By, At: at / 1000, Head: 5}, note)
	require.Equal(t, "user", note.By.Kind)
	require.NotEmpty(t, note.By.User)
	require.True(t, ids.Valid(note.ID, "vac"))

	// Who may not read is not noted as a reader.
	status, _, _ = w.get(w.reader, records+"?content=true")
	require.Equal(t, 403, status)
	require.Len(t, w.h.notes, 1)
}

// Without the entry nothing is handed out: neither when nobody writes it, nor when the command cannot be sent.
func TestTrace_NothingIsHandedOutWithoutTheEntry(t *testing.T) {
	for name, fail := range map[string]func(h *held){
		"nobody writes": func(h *held) { h.deaf = true },
		"no queue":      func(h *held) { h.noQueue = true },
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			fail(w.h)
			stream := "/vor/v1/senders/" + w.anna.ID + "/streams/" + run
			status, answer, code := w.get(w.admin, stream+"/records?content=true")
			require.Equal(t, [2]any{503, "trace_unavailable"}, [2]any{status, code})
			require.NotContains(t, answer, "records")
			status, _, _ = w.get(w.admin, stream+"/records")
			require.Equal(t, 200, status, "a list needs no entry")
		})
	}
}

// The entry of another read does not count.
func TestTrace_TheEntryOfAnotherReadDoesNotCount(t *testing.T) {
	w := newWorld(t)
	w.h.deaf = true
	w.h.write(ids.New("vac"))
	status, _, code := w.get(w.admin, "/vor/v1/senders/"+w.anna.ID+"/streams/"+run+"/records?content=true")
	require.Equal(t, [2]any{503, "trace_unavailable"}, [2]any{status, code})
}

func TestTrace_ACheckInPlaceIsNoted(t *testing.T) {
	s := send(t, true)
	s.verify()
	require.Len(t, s.w.h.notes, 1)
	require.Equal(t, [4]any{domain.AccessVerify, s.run, int64(0), int64(0)},
		[4]any{s.w.h.notes[0].What, s.w.h.notes[0].Stream, s.w.h.notes[0].From, s.w.h.notes[0].To})
	s.w.h.deaf = true
	status, answer, code := s.w.call(http.MethodPost, s.w.reader, s.path)
	require.Equal(t, [2]any{503, "trace_unavailable"}, [2]any{status, code})
	require.NotContains(t, answer, "verdict")
}

func TestAccesses(t *testing.T) {
	w := newWorld(t)
	ref, key, one, two := ids.New("vp"), ids.New("vp"), ids.New("vac"), ids.New("vac")
	w.h.accesses = []domain.AccessAt{
		w.h.write(one, record.Field("what", record.TextValue("content")), record.Field("device_id", record.TextValue(deviceOne)),
			record.Field("stream", record.TextValue(run)), record.Field("from", record.WholeValue(2)), record.Field("to", record.WholeValue(4)),
			record.Field("by", record.ObjectValue(record.Field("kind", record.TextValue("key")), record.Field("ref", record.TextValue(key)),
				record.Field("for", record.TextValue(ref)))), record.Field("as", record.TextValue("member"))),
		w.h.write(two, record.Field("what", record.TextValue("copy")), record.Field("as", record.TextValue("member")),
			record.Field("by", record.ObjectValue(record.Field("ref", record.TextValue(ref))))),
	}
	status, answer, _ := w.get(w.reader, "/vor/v1/access?limit=1&sender="+w.anna.ID+"&stream="+run+"&by="+ref+
		"&from=2027-01-01T00:00:00Z&to=2027-01-02T00:00:00Z")
	require.Equal(t, 200, status)
	require.Equal(t, []any{map[string]any{"id": one, "what": "content", "device_id": deviceOne, "sender": w.anna.ID, "stream": run, "from": 2.0,
		"to": 4.0, "by": key, "for": ref, "as": "member", "block": 6.0, "at": stamp(at)}}, answer["accesses"])
	require.Equal(t, [3]string{deviceOne, run, ref}, [3]string{w.h.asked.Device, w.h.asked.Stream, w.h.asked.Ref})
	require.Equal(t, int64(86_400_000_000), w.h.asked.To-w.h.asked.From)
	status, _, _ = w.get(w.reader, "/vor/v1/access?cursor="+answer["next_cursor"].(string))
	require.Equal(t, 200, status)
	require.Equal(t, w.h.accesses[0], w.h.asked.After)
	_, answer, _ = w.get(w.reader, "/vor/v1/access")
	require.Equal(t, map[string]any{"id": two, "what": "copy", "by": ref, "as": "member", "block": 7.0, "at": stamp(at)}, answer["accesses"].([]any)[1])
	require.NotContains(t, answer, "next_cursor")
	require.Empty(t, w.h.notes, "the list itself is no read of content")

	for query, field := range map[string]string{"sender=x": "sender", "by=anna": "by", "from=x": "from", "cursor=abc": "cursor",
		"from=2027-01-02T00:00:00Z&to=2027-01-01T00:00:00Z": "to"} {
		status, answer, code := w.get(w.reader, "/vor/v1/access?"+query)
		require.Equal(t, [3]any{400, "invalid_request", field}, [3]any{status, code, answer["field"]}, query)
	}
	status, _, code := w.get(w.reader, "/vor/v1/access?sender=snd_"+ids.New("snd")[4:])
	require.Equal(t, [2]any{404, "sender_not_found"}, [2]any{status, code})
	status, _, _ = w.get(w.guest, "/vor/v1/access")
	require.Equal(t, 403, status)

	// A row that names another entry than the block holds is not shown.
	w.h.blocks[5].Entries[1].Kind = ledger.KindExport
	status, answer, code = w.get(w.reader, "/vor/v1/access")
	require.Equal(t, [3]any{503, "store_unavailable", "index"}, [3]any{status, code, answer["store"]})
}
