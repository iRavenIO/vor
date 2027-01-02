package query

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/domain"
)

// noCache is a cache that does not answer.
type noCache struct{}

func (noCache) Get(context.Context, string) (string, bool, error) {
	return "", false, errors.New("no cache")
}
func (noCache) Set(context.Context, string, string, time.Duration) error {
	return errors.New("no cache")
}

func (w *world) auditor(session string, rights ...string) string {
	return w.issuer.Token(w.t, map[string]any{"role": "auditor", "sub": ids.New("usr"), "sid": session, "rights": rights})
}

// The first request of a session is noted before it is answered, and no other request of it.
func TestSession_TheFirstRequestIsNoted(t *testing.T) {
	w := newWorld(t)
	one := w.auditor(ids.New("ses"))
	for range 3 {
		status, _, code := w.get(one, "/vor/v1/senders")
		require.Equal(t, 200, status, code)
	}
	require.Len(t, w.h.notes, 1)
	note := w.h.notes[0]
	require.Equal(t, domain.AccessNote{V: domain.NoteForm, ID: note.ID, What: domain.AccessSession, By: note.By, At: at / 1000, Head: 5}, note)
	require.Equal(t, "auditor", note.By.As)
	require.NotEmpty(t, note.By.User)

	status, _, _ := w.get(w.auditor(ids.New("ses")), "/vor/v1/ledger/head")
	require.Equal(t, 200, status)
	require.Len(t, w.h.notes, 2, "another session")
	status, _, _ = w.get(w.reader, "/vor/v1/senders")
	require.Equal(t, 200, status)
	require.Len(t, w.h.notes, 2, "a reader has no session")
}

// Nothing is answered without the entry, and the next request tries again.
func TestSession_NothingIsAnsweredWithoutTheEntry(t *testing.T) {
	w := newWorld(t)
	token := w.auditor(ids.New("ses"))
	w.h.deaf = true
	status, answer, code := w.get(token, "/vor/v1/senders")
	require.Equal(t, [2]any{503, "trace_unavailable"}, [2]any{status, code})
	require.NotContains(t, answer, "senders")
	w.h.deaf = false
	status, _, _ = w.get(token, "/vor/v1/senders")
	require.Equal(t, 200, status)
	require.Len(t, w.h.notes, 2)

	w.service.Sessions = noCache{}
	status, _, code = w.get(token, "/vor/v1/senders")
	require.Equal(t, [2]any{503, "trace_unavailable"}, [2]any{status, code})
	status, _, _ = w.get(w.admin, "/vor/v1/senders")
	require.Equal(t, 200, status, "nobody else needs the cache")
}

// Content is for the auditor whom the owner let, and the read says that it was an auditor.
func TestSession_ContentNeedsTheGrant(t *testing.T) {
	w := newWorld(t)
	path := "/vor/v1/senders/" + w.anna.ID + "/streams/" + run + "/records?content=true"
	status, _, _ := w.get(w.auditor(ids.New("ses")), path)
	require.Equal(t, 403, status)
	status, answer, code := w.get(w.auditor(ids.New("ses"), "vor.content.read"), path)
	require.Equal(t, 200, status, code)
	require.NotEmpty(t, answer["records"])
	last := w.h.notes[len(w.h.notes)-1]
	require.Equal(t, [2]string{"content", "auditor"}, [2]string{last.What, last.By.As})
}
