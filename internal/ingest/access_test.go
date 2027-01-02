package ingest

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

func newReads(t *testing.T) (*world, *Reads, domain.AccessNote) {
	w := newWorld(t)
	c, now := w.copy(), time.Now()
	return w, &Reads{People: c.people, Ledger: c.Ledger, Blocks: w.reader(), Clock: testkit.Clock(now)},
		domain.AccessNote{V: domain.NoteForm, ID: ids.New("vac"), What: domain.AccessContent, Device: device(7), Stream: exportRun, From: 2, To: 9,
			By: domain.ExportBy{Kind: "user", User: "usr_" + ids.New("usr")[4:]}, At: now.UnixMilli()}
}

func TestReads_TheSameCommandTwiceIsOneEntry(t *testing.T) {
	w, x, note := newReads(t)
	require.NoError(t, x.Note(t.Context(), note))
	require.NoError(t, x.Note(t.Context(), note))
	lines, _ := entriesOf(t, w, ledger.KindAccess)
	require.Len(t, lines, 1)
	value, err := record.Parse([]byte(lines[0]), record.MaxLine)
	require.NoError(t, err)
	text := func(name string) string { out, _ := value.Get(name).Text(); return out }
	require.Equal(t, []string{note.ID, "content", device(7), exportRun, "member"},
		[]string{text("id"), text("what"), text("device_id"), text("stream"), text("as")})
	from, _ := value.Get("from").Whole()
	to, _ := value.Get("to").Whole()
	require.Equal(t, [2]int64{2, 9}, [2]int64{from, to})
	ref, _ := value.Get("by").Get("ref").Text()
	require.True(t, ids.Valid(ref, "vp"))
	require.NotContains(t, lines[0], note.By.User, "nothing in the entry says who it was")
}

// What an auditor does says so: the begin of a session, and a read.
func TestReads_AnAuditor(t *testing.T) {
	w, x, read := newReads(t)
	read.By.As = domain.AsAuditor
	session := read
	session.ID, session.What, session.Device, session.Stream, session.From, session.To = ids.New("vac"), domain.AccessSession, "", "", 0, 0
	require.NoError(t, x.Note(t.Context(), session))
	require.NoError(t, x.Note(t.Context(), read))
	lines, _ := entriesOf(t, w, ledger.KindAccess)
	require.Len(t, lines, 2)
	for i, what := range []string{"session", "content"} {
		value, err := record.Parse([]byte(lines[i]), record.MaxLine)
		require.NoError(t, err)
		said, _ := value.Get("what").Text()
		as, _ := value.Get("as").Text()
		_, of := value.Get("device_id").Text()
		require.Equal(t, [3]any{what, "auditor", what == "content"}, [3]any{said, as, of})
	}
}

func TestReads_WhatIsNotEntered(t *testing.T) {
	w, x, good := newReads(t)
	for name, change := range map[string]func(n *domain.AccessNote){
		"another form": func(n *domain.AccessNote) { n.V++ },
		"no id":        func(n *domain.AccessNote) { n.ID = "one" },
		"an export":    func(n *domain.AccessNote) { n.What = domain.AccessExport },
		"no stream":    func(n *domain.AccessNote) { n.Stream = "" },
		"nobody":       func(n *domain.AccessNote) { n.By.User = "" },
		"another role": func(n *domain.AccessNote) { n.By.As = "owner" },
		"a session of a member": func(n *domain.AccessNote) {
			n.What, n.Device, n.Stream, n.From, n.To = domain.AccessSession, "", "", 0, 0
		},
		"a session with a stream": func(n *domain.AccessNote) { n.What, n.By.As = domain.AccessSession, domain.AsAuditor },
		"a late answer":           func(n *domain.AccessNote) { n.At -= 2 * accessAge.Milliseconds() },
	} {
		note := good
		change(&note)
		require.NoError(t, x.Note(t.Context(), note), name)
	}
	lines, _ := entriesOf(t, w, ledger.KindAccess)
	require.Empty(t, lines)
}

// Many reads at once each have their entry.
func TestReads_Begin(t *testing.T) {
	w, x, note := newReads(t)
	const many = 3 * mostAccesses
	for range many {
		note.ID = ids.New("vac")
		x.Begin(t.Context(), note)
	}
	for range mostAccesses {
		x.slots <- struct{}{}
	}
	lines, _ := entriesOf(t, w, ledger.KindAccess)
	require.Len(t, lines, many)
}
