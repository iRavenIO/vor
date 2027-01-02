package verify_test

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/verify"
)

const stream = "run_01MB9Z2947M7QCQTK1N3GPZFY5"

func ledger(t *testing.T, b *book, who verify.Who) verify.Report {
	t.Helper()
	r, err := verify.CheckLedger(b.files(), idsOf(b.sign), who)
	require.NoError(t, err)
	return r
}

func received(class string, first, last int64) record.Value {
	members := []record.Member{text("kind", "segment"), text("device_id", device), text("stream", stream), whole("first", first),
		whole("last", last), text("head", record.HashOf([]byte("head")).String())}
	if class != "" {
		members = append(members, text("class", class))
	}
	return entry(members...)
}

func tombstone(cause string, first, last int64, by record.Value) record.Value {
	return entry(text("kind", "tombstone"), text("device_id", device), text("stream", stream), whole("first", first), whole("last", last),
		text("cause", cause), record.Field("by", by))
}

func class(name string, days int64, ground string) record.Value {
	return entry(text("kind", "retention"), text("class", name), whole("min_days", days), text("ground", ground))
}

var system = entry(text("kind", "system"))

func TestLedger_ProvenWithTheKeysOfVor(t *testing.T) {
	b := newBook(t, vorSeed)
	b.add(received("", 1, 4), entry(text("kind", "witness")))
	b.add(entry(text("kind", "idle")))
	r := ledger(t, b, nil)
	require.Equal(t, verify.Proven, r.State, r.Verdict())
	require.Equal(t, 0, r.Exit())
	require.Contains(t, r.Said, "3 blocks with 4 entries, the newest is block 3 of 2027-01-02 10:03:00 UTC")
	require.Contains(t, r.Said, `entries of the kind "witness", which this version does not know: 1`)

	// Without the ids the copy was checked with the keys that it brings.
	r, err := verify.CheckLedger(b.files(), nil, nil)
	require.NoError(t, err)
	require.Equal(t, verify.FitsTogether, r.State)
	require.Equal(t, 1, r.Exit())
	// With the ids of other keys no header is signed.
	r, err = verify.CheckLedger(b.files(), idsOf(newBook(t, 8).sign), nil)
	require.NoError(t, err)
	faulted(t, r, verify.FaultReceipt)
	// A whole ledger of somebody else is no better.
	r, err = verify.CheckLedger(newBook(t, 8).files(), idsOf(b.sign), nil)
	require.NoError(t, err)
	faulted(t, r, verify.FaultReceipt)
}

func TestLedger_Faults(t *testing.T) {
	b := newBook(t, vorSeed)
	b.add(received("", 1, 4))
	b.add(entry(text("kind", "idle")))
	files := b.files()
	check := func(files [][]byte) verify.Report {
		t.Helper()
		r, err := verify.CheckLedger(files, idsOf(b.sign), nil)
		require.NoError(t, err)
		return r
	}
	// A block is missing. Without the first one the copy brings no key, so no header is signed.
	faulted(t, check([][]byte{files[0], files[2]}), verify.FaultChain)
	faulted(t, check(files[1:]), verify.FaultReceipt)
	// An entry was taken out of a block, and one was changed.
	faulted(t, check([][]byte{files[0], files[1][:len(files[1])-len(b.pages[1].lines[0])-1], files[2]}), verify.FaultEntries)
	other, err := entry(text("kind", "idle")).Canonical()
	require.NoError(t, err)
	faulted(t, check([][]byte{files[0], append(append(append([]byte{}, b.pages[1].signed...), '\n'), append(other, '\n')...), files[2]}),
		verify.FaultEntries)
	// A changed byte in a header.
	broken := append([]byte{}, files[2]...)
	broken[10] ^= 1
	r, err := verify.CheckLedger([][]byte{files[0], files[1], broken}, idsOf(b.sign), nil)
	if err == nil {
		require.Equal(t, verify.Fault, r.State)
	} else {
		require.ErrorIs(t, err, verify.ErrForm)
	}
	// Nothing, and something that is no block.
	_, err = verify.CheckLedger(nil, nil, nil)
	require.ErrorIs(t, err, verify.ErrForm)
	_, err = verify.CheckLedger([][]byte{[]byte("no block")}, nil, nil)
	require.ErrorIs(t, err, verify.ErrForm)
}

func TestLedger_ADeletionUnderTheFloor(t *testing.T) {
	t.Run("one day after receipt in a class of 180 days", func(t *testing.T) {
		b := newBook(t, vorSeed)
		b.add(class("long", 180, "law"))
		b.add(received("long", 1, 4))
		b.pass(24 * time.Hour)
		b.add(tombstone("request", 1, 4, system))
		faulted(t, ledger(t, b, nil), verify.FaultRetention)
	})
	t.Run("after the floor", func(t *testing.T) {
		b := newBook(t, vorSeed)
		b.add(class("long", 180, "law"))
		b.add(received("long", 1, 4))
		b.pass(181 * 24 * time.Hour)
		b.add(tombstone("request", 1, 4, system))
		r := ledger(t, b, nil)
		require.Equal(t, verify.Proven, r.State, r.Verdict())
		require.Contains(t, r.Said, "the floors were held against times that are the installation's own clock")
		require.Contains(t, r.Said, fmt.Sprintf("block 4 of 2027-07-02 10:04:00 UTC: a tombstone ends the records 1 to 4 of the stream %s of device %s "+
			"(request), by the system", stream, device))
	})
	t.Run("with a time from outside between", func(t *testing.T) {
		b := newBook(t, vorSeed)
		b.add(class("long", 180, "law"))
		b.add(received("long", 1, 4))
		b.pass(181 * 24 * time.Hour)
		a := b.authority()
		b.add(b.stampOver(a, 3))
		b.add(tombstone("request", 1, 4, system))
		r, err := verify.CheckLedger(b.files(), idsOf(b.sign), nil, a.Root)
		require.NoError(t, err)
		require.Equal(t, verify.Proven, r.State, r.Verdict())
		require.Contains(t, r.Said, "a time from outside lies between each receipt and the end that was held against its floor")
		// A stamp that nobody could check is no time from outside.
		require.Contains(t, ledger(t, b, nil).Said, "the floors were held against times that are the installation's own clock")
	})
	t.Run("the floor is the one in force at the deletion", func(t *testing.T) {
		b := newBook(t, vorSeed)
		b.add(class("long", 1, "law"))
		b.add(received("long", 1, 4))
		// The class rises, from a time that lies after the deletion.
		b.add(entry(text("kind", "retention"), text("class", "long"), whole("min_days", 180), text("ground", "law"),
			whole("from", begun.Add(30*24*time.Hour).UnixMicro())))
		b.pass(2 * 24 * time.Hour)
		b.add(tombstone("request", 1, 4, system))
		require.Equal(t, verify.Proven, ledger(t, b, nil).State)
	})
	t.Run("only the records of the tombstone count", func(t *testing.T) {
		b := newBook(t, vorSeed)
		b.add(class("long", 180, "law"))
		b.add(received("", 1, 4))
		b.add(received("long", 5, 8))
		b.add(tombstone("retention", 1, 4, system))
		r := ledger(t, b, nil)
		require.Equal(t, verify.Proven, r.State, r.Verdict())
		require.Contains(t, r.Said, fmt.Sprintf("records 1 to 4 ended by retention on 2027-01-02 10:05:00 UTC (stream %s of device %s, block 5)",
			stream, device))
	})
	t.Run("an erasure in a class of the organisation's own choice", func(t *testing.T) {
		b := newBook(t, vorSeed)
		b.add(class("own", 180, "policy"))
		b.add(received("own", 1, 4))
		b.add(tombstone("erasure", 1, 4, system))
		r := ledger(t, b, nil)
		require.Equal(t, verify.Proven, r.State, r.Verdict())
		require.Contains(t, r.Said, "block 4: this erasure ended records before the floor of a class whose ground is policy")
	})
	t.Run("an erasure in a class of the law", func(t *testing.T) {
		b := newBook(t, vorSeed)
		b.add(class("long", 180, "law"))
		b.add(received("long", 1, 4))
		b.add(tombstone("erasure", 1, 4, system))
		faulted(t, ledger(t, b, nil), verify.FaultRetention)
	})
	t.Run("a change that is withdrawn", func(t *testing.T) {
		withdrawn := func(from int64) record.Value {
			return entry(text("kind", "withdrawn"), text("class", "long"), whole("from", from))
		}
		from := begun.Add(7 * 24 * time.Hour).UnixMicro()
		rise := entry(text("kind", "retention"), text("class", "long"), whole("min_days", 180), text("ground", "law"), whole("from", from))
		b := newBook(t, vorSeed)
		b.add(class("long", 90, "law"))
		b.add(rise)
		b.add(withdrawn(from))
		b.add(class("long", 100, "law"))
		r := ledger(t, b, nil)
		require.Equal(t, verify.Proven, r.State, r.Verdict())
		b = newBook(t, vorSeed)
		b.add(rise)
		b.pass(8 * 24 * time.Hour)
		b.add(withdrawn(from))
		faulted(t, ledger(t, b, nil), verify.FaultRetention)
		b = newBook(t, vorSeed)
		b.add(rise)
		b.add(withdrawn(from + 1))
		faulted(t, ledger(t, b, nil), verify.FaultRetention)
	})
	t.Run("a class that is made weaker", func(t *testing.T) {
		b := newBook(t, vorSeed)
		b.add(class("long", 180, "law"))
		b.add(class("long", 90, "law"))
		faulted(t, ledger(t, b, nil), verify.FaultRetention)
		b = newBook(t, vorSeed)
		b.add(class("long", 180, "claims"))
		b.add(class("long", 180, "policy"))
		faulted(t, ledger(t, b, nil), verify.FaultRetention)
		b = newBook(t, vorSeed)
		b.add(class("long", 180, "policy"))
		b.add(class("long", 365, "law"))
		require.Equal(t, verify.Proven, ledger(t, b, nil).State)
	})
}

// opening gives the line of a file of openings, and the commitment that the ledger holds of it.
func opening(t *testing.T, ref, name string) ([]byte, string) {
	t.Helper()
	o := entry(text("id", "usr_01MB9Z2947M7QCQTK1N3GPZFY5"), text("kind", "person"), text("name", name),
		text("salt", base64.StdEncoding.EncodeToString([]byte("a salt of thirty-two bytes, here"))))
	canonical, err := o.Canonical()
	require.NoError(t, err)
	line, err := json.Marshal(map[string]any{"ref": ref, "opening": json.RawMessage(canonical)})
	require.NoError(t, err)
	return append(line, '\n'), record.HashOf(canonical).String()
}

func TestLedger_WhoActed(t *testing.T) {
	const ref = "vp_01mb9z2947m7qcqtk1n3gpzfy5"
	right, commit := opening(t, ref, "Anna Example")
	b := newBook(t, vorSeed)
	b.add(entry(text("kind", "person"), text("ref", ref), text("commit", commit)))
	b.add(received("", 1, 4))
	b.add(tombstone("request", 1, 4, entry(text("kind", "person"), text("ref", ref))))
	said := func(file []byte) []string {
		t.Helper()
		var who verify.Who
		if file != nil {
			var err error
			who, err = verify.ReadWho(file)
			require.NoError(t, err)
		}
		r := ledger(t, b, who)
		require.Equal(t, verify.Proven, r.State, r.Verdict())
		return r.Said
	}
	line := "block 4 of 2027-01-02 10:04:00 UTC: a tombstone ends the records 1 to 4 of the stream " + stream + " of device " + device + " (request), by "
	require.Contains(t, said(right), line+`person "Anna Example" (`+ref+`)`)
	// Without a file, with an opening of another name, and with one of another reference, nobody is named.
	require.Contains(t, said(nil), line+"actor not opened ("+ref+")")
	wrong, _ := opening(t, ref, "Ben Example")
	require.Contains(t, said(wrong), line+"actor not opened ("+ref+")")
	other, _ := opening(t, "vp_01mb9z2947m7qcqtk1n3gpzfy6", "Anna Example")
	require.Contains(t, said(other), line+"actor not opened ("+ref+")")

	// Where two persons ended the records, both are named.
	b.add(received("", 5, 8))
	b.add(record.ObjectValue(append(tombstone("request", 1, 8, system).Members(), record.Field("second", entry(text("kind", "person"), text("ref", ref))))...))
	require.Contains(t, said(right), "block 6 of 2027-01-02 10:06:00 UTC: a tombstone ends the records 1 to 8 of the stream "+stream+" of device "+device+
		` (request), by the system, confirmed by person "Anna Example" (`+ref+`)`)

	for _, bad := range []string{"no json", `{"ref":"vp_x"}`, `{"ref":"vp_x","opening":{"id":"a","kind":"person","name":"b"}}`,
		`{"ref":"vp_x","opening":{"id":"a","kind":"person","name":"b","salt":"c","more":"d"}}`} {
		_, err := verify.ReadWho([]byte(bad))
		require.ErrorIs(t, err, verify.ErrForm, bad)
	}
}

func TestHeads(t *testing.T) {
	b := newBook(t, vorSeed)
	b.add(entry(text("kind", "idle")))
	b.add(entry(text("kind", "idle")))
	b.add(entry(text("kind", "idle")))
	header := func(b *book, n int) []byte { return []byte(base64.StdEncoding.EncodeToString(b.pages[n-1].signed)) }
	heads := func(a, c, between []byte) verify.Report {
		t.Helper()
		r, err := verify.CheckHeads(a, c, between)
		require.NoError(t, err)
		return r
	}

	t.Run("the same block", func(t *testing.T) {
		r := heads(header(b, 2), b.pages[1].signed, nil)
		require.Equal(t, verify.Connected, r.State)
		require.Equal(t, "one chain, signatures not checked", r.Verdict())
		require.Equal(t, 0, r.Exit())
		require.Contains(t, r.Said, "the two headers are the same block")
	})
	t.Run("a split", func(t *testing.T) {
		// The same keys sign another block 3 after the same block 2.
		other := newBook(t, vorSeed)
		other.add(entry(text("kind", "idle")))
		other.add(entry(text("kind", "idle"), text("other", "entry")))
		r := heads(header(b, 3), header(other, 3), nil)
		faulted(t, r, verify.FaultSplit)
		require.Contains(t, r.Said, string(header(b, 3)))
		require.Contains(t, r.Said, string(header(other, 3)))
	})
	t.Run("two numbers that the headers between connect", func(t *testing.T) {
		lines := append(append(header(b, 2), '\n'), header(b, 3)...)
		r := heads(header(b, 4), header(b, 1), lines)
		require.Equal(t, verify.Connected, r.State, r.Verdict())
		require.Contains(t, r.Said, "the chain connects block 1 to block 4")
		// The same as the read route gives a page of blocks.
		page, err := json.Marshal(map[string]any{"blocks": []map[string]any{{"n": 2, "header": string(header(b, 2))},
			{"n": 3, "header": string(header(b, 3))}}})
		require.NoError(t, err)
		require.Equal(t, verify.Connected, heads(header(b, 1), header(b, 4), page).State)
		// Two blocks that follow each other need nothing between.
		require.Equal(t, verify.Connected, heads(header(b, 1), header(b, 2), nil).State)
	})
	t.Run("two numbers that nothing connects", func(t *testing.T) {
		faulted(t, heads(header(b, 1), header(b, 4), nil), verify.FaultChain)
		faulted(t, heads(header(b, 1), header(b, 4), header(b, 2)), verify.FaultChain)
		other := newBook(t, vorSeed)
		other.add(entry(text("kind", "idle"), text("other", "entry")))
		other.add(entry(text("kind", "idle")))
		faulted(t, heads(header(b, 1), header(other, 3), header(b, 2)), verify.FaultChain)
	})
	t.Run("a header between that is another block of the end", func(t *testing.T) {
		other := newBook(t, vorSeed)
		other.add(entry(text("kind", "idle")))
		other.add(entry(text("kind", "idle"), text("other", "entry")))
		faulted(t, heads(header(b, 1), header(b, 3), append(append(header(b, 2), '\n'), header(other, 3)...)), verify.FaultSplit)
	})
	t.Run("what is no header", func(t *testing.T) {
		_, err := verify.CheckHeads([]byte("nothing"), header(b, 1), nil)
		require.ErrorIs(t, err, verify.ErrForm)
		_, err = verify.CheckHeads(header(b, 1), header(b, 3), []byte("nothing"))
		require.ErrorIs(t, err, verify.ErrForm)
	})
}

// Every state is computed again from the entries before it: an entry with another one is a fault.
func TestLedger_TheState(t *testing.T) {
	const device = "0192f0c4-0000-7000-8000-000000000001"
	digest := func(text string) string { return "sha384:" + record.DigestOf([]byte(text)).SHA384 }
	hold := `{"device_id":"` + device + `","id":"vh_one","scope":"sender"}`
	class := `{"changes":[{"ground":"law","min_days":180}],"class":"long"}`
	with := digest(`{"classes":[` + class + `],"holds":[` + hold + `]}`)
	for name, c := range map[string]struct {
		states [3]string
		fault  string
	}{
		"as they are":                     {[3]string{digest(`{"classes":[` + class + `],"holds":[]}`), with, digest(`{"classes":[` + class + `],"holds":[]}`)}, ""},
		"of a hold that the ledger lacks": {[3]string{with, with, with}, verify.FaultState},
		"one that did not change":         {[3]string{digest(`{"classes":[` + class + `],"holds":[]}`), with, with}, verify.FaultState},
	} {
		b := newBook(t, 1)
		b.add(entry(text("kind", "retention"), text("class", "long"), whole("min_days", 180), text("ground", "law"), text("state", c.states[0])))
		b.add(entry(text("kind", "hold"), text("id", "vh_one"), text("scope", "sender"), text("device_id", device), text("state", c.states[1])))
		b.add(entry(text("kind", "release"), text("hold", "vh_one"), text("state", c.states[2])))
		r, err := verify.CheckLedger(b.files(), idsOf(b.sign), nil)
		require.NoError(t, err)
		got := ""
		if r.Fault != nil {
			got = r.Fault.Kind
		}
		require.Equal(t, c.fault, got, name)
	}
}
