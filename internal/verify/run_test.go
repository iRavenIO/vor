package verify_test

import (
	"encoding/base64"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/apitest"
	"github.com/iRavenIO/vor/internal/verify"
)

// exported is an export of an ended run: a ledger with the run in two segments, and the two files.
func exported(t *testing.T, ended bool) (*sending, *book, verify.RunFiles) {
	t.Helper()
	s := newSending(t, ended)
	b := newBook(t, vorSeed)
	b.add(s.segment(s.lines, 1, 2))
	b.add(entry(text("kind", "idle")))
	b.add(s.segment(s.lines, 3, s.last))
	return s, b, verify.RunFiles{Run: s.file(t, s.lines), Evidence: b.evidence(device, s.run).bytes(t), SenderKeys: idsOf(s.d.Signers),
		VorKeys: idsOf(b.sign)}
}

func check(t *testing.T, in verify.RunFiles) verify.Report {
	t.Helper()
	r, err := verify.CheckRun(in)
	require.NoError(t, err)
	return r
}

func faulted(t *testing.T, r verify.Report, kind string) {
	t.Helper()
	require.Equal(t, verify.Fault, r.State, r.Said)
	require.NotNil(t, r.Fault)
	require.Equal(t, kind, r.Fault.Kind, r.Fault.String())
	require.Equal(t, 1, r.Exit())
	require.Equal(t, r.Fault.String(), r.Verdict())
}

func TestRun_ProvenWithTheKeysAndNotWithout(t *testing.T) {
	_, _, in := exported(t, true)
	r := check(t, in)
	require.Equal(t, verify.Proven, r.State, r.Verdict())
	require.Equal(t, "proven", r.Verdict())
	require.Equal(t, 0, r.Exit())

	for _, some := range []verify.RunFiles{
		{Run: in.Run, Evidence: in.Evidence},
		{Run: in.Run, Evidence: in.Evidence, SenderKeys: in.SenderKeys},
		{Run: in.Run, Evidence: in.Evidence, VorKeys: in.VorKeys},
	} {
		r = check(t, some)
		require.Equal(t, verify.FitsTogether, r.State, r.Verdict())
		require.Equal(t, "fits together, keys not compared", r.Verdict())
		require.Equal(t, 1, r.Exit())
	}
}

func TestRun_ALiveRunIsProvenUpToItsSeal(t *testing.T) {
	s, _, in := exported(t, false)
	r := check(t, in)
	require.Equal(t, verify.NotEnded, r.State, r.Verdict())
	require.Equal(t, fmt.Sprintf("proven up to record %d, not ended", s.last), r.Verdict())
	require.Equal(t, 0, r.Exit())

	// One record before the seal is taken away.
	fewer := append(append([][]byte{}, s.lines[:2]...), s.lines[3:]...)
	in.Run = s.file(t, fewer)
	r = check(t, in)
	require.Equal(t, verify.Fault, r.State)
	require.Equal(t, 1, r.Exit())
}

// Whoever holds the keys of Vör can write the whole ledger again. The records of the sender still stand against it.
func TestRun_ASegmentRewrittenAndTheLedgerSignedAgain(t *testing.T) {
	s := newSending(t, true)
	forged := append([][]byte{}, s.lines...)
	forged[1] = []byte(string(forged[1][:len(forged[1])-1]) + ` }`)
	b := newBook(t, vorSeed)
	b.add(s.segment(forged, 1, 2))
	b.add(s.segment(forged, 3, s.last))
	r := check(t, verify.RunFiles{Run: s.file(t, forged), Evidence: b.evidence(device, s.run).bytes(t), SenderKeys: idsOf(s.d.Signers),
		VorKeys: idsOf(b.sign)})
	require.Equal(t, verify.Fault, r.State, r.Verdict())
}

func TestRun_AnExportSignedWithKeysOfOnesOwn(t *testing.T) {
	s, _, honest := exported(t, true)
	// Somebody makes the same run with a sender of their own, and a ledger of their own.
	d := apitest.NewSender(t, device, 9)
	own := &sending{d: d, run: d.Run(t, s.run)}
	d.Add(t, own.run, 4)
	d.Seal(t, own.run)
	own.last = d.End(t, own.run)
	own.read(t)
	theirs := newBook(t, 8)
	theirs.add(own.segment(own.lines, 1, own.last))
	forged := verify.RunFiles{Run: own.file(t, own.lines), Evidence: theirs.evidence(device, own.run).bytes(t)}

	// With no ids it fits together, which proves nothing.
	require.Equal(t, verify.FitsTogether, check(t, forged).State)
	// With the true ids it is a fault, whichever half is the forged one.
	forged.SenderKeys, forged.VorKeys = honest.SenderKeys, honest.VorKeys
	faulted(t, check(t, forged), verify.FaultReceipt)
	faulted(t, check(t, verify.RunFiles{Run: forged.Run, Evidence: honest.Evidence, SenderKeys: honest.SenderKeys, VorKeys: honest.VorKeys}),
		verify.FaultHead)
	faulted(t, check(t, verify.RunFiles{Run: honest.Run, Evidence: forged.Evidence, SenderKeys: honest.SenderKeys, VorKeys: honest.VorKeys}),
		verify.FaultReceipt)
	// Only the ids of the forger prove the forged files.
	forged.SenderKeys, forged.VorKeys = idsOf(d.Signers), idsOf(theirs.sign)
	require.Equal(t, verify.Proven, check(t, forged).State)
}

// Each member of a header and of an entry of an evidence file is changed, one at a time.
func TestRun_EveryMemberChangedIsAFault(t *testing.T) {
	s, b, in := exported(t, true)
	notProven := func(name string, ev *evidence) {
		t.Helper()
		in := in
		in.Evidence = ev.bytes(t)
		r, err := verify.CheckRun(in)
		if err != nil {
			require.ErrorIs(t, err, verify.ErrForm, name)
			return
		}
		require.Equal(t, verify.Fault, r.State, name)
	}
	fresh := func() *evidence { return b.evidence(device, s.run) }
	for i, p := range b.pages {
		for _, name := range namesOf(t, p.signed) {
			ev := fresh()
			ev.blocks[i].Header = base64.StdEncoding.EncodeToString(without(t, p.signed, name))
			if i == len(b.pages)-1 {
				ev.head = ev.blocks[i].Header
			}
			notProven("header "+name, ev)
		}
		for j, line := range p.lines {
			for _, name := range namesOf(t, line) {
				ev := fresh()
				ev.blocks[i].Entries[j] = string(without(t, line, name))
				notProven("entry "+name, ev)
			}
			// A hash of an entry, and an entry less.
			ev := fresh()
			ev.blocks[i].Hashes[j] = record.HashOf([]byte("other")).String()
			notProven("entry hash", ev)
			ev = fresh()
			ev.blocks[i].Hashes = ev.blocks[i].Hashes[:j]
			notProven("entry hash gone", ev)
		}
	}
	for _, name := range []string{"origin", "tenant", "device_id", "stream"} {
		ev := fresh()
		ev.first[name] += "x"
		notProven("first line "+name, ev)
	}
	// The newest header is one of another ledger.
	ev := fresh()
	ev.head = newBook(t, 8).evidence(device, s.run).head
	notProven("head", ev)
}

func TestRun_AHeaderOfAnotherInstallation(t *testing.T) {
	for name, change := range map[string]func(m map[string]record.Value){
		"origin": func(m map[string]record.Value) { m["origin"] = record.TextValue("https://other.example") },
		"tenant": func(m map[string]record.Value) { m["tenant"] = record.TextValue("tnt_two") },
		"epoch":  func(m map[string]record.Value) { m["epoch"] = record.WholeValue(2) },
	} {
		t.Run(name, func(t *testing.T) {
			s := newSending(t, true)
			b := newBook(t, vorSeed)
			b.add(s.segment(s.lines, 1, 2))
			// The header is signed by the true keys of Vör, for somewhere else.
			b.change = func(_ int64, m map[string]record.Value) { change(m) }
			b.add(s.segment(s.lines, 3, s.last))
			faulted(t, check(t, verify.RunFiles{Run: s.file(t, s.lines), Evidence: b.evidence(device, s.run).bytes(t),
				SenderKeys: idsOf(s.d.Signers), VorKeys: idsOf(b.sign)}), verify.FaultReceipt)
		})
	}
}

func TestRun_TheEntriesMustCoverTheRunAndTheChainMustHold(t *testing.T) {
	s := newSending(t, true)
	files := func(b *book) verify.RunFiles {
		return verify.RunFiles{Run: s.file(t, s.lines), Evidence: b.evidence(device, s.run).bytes(t), SenderKeys: idsOf(s.d.Signers),
			VorKeys: idsOf(b.sign)}
	}
	t.Run("a gap", func(t *testing.T) {
		b := newBook(t, vorSeed)
		b.add(s.segment(s.lines, 1, 2), s.segment(s.lines, 4, s.last))
		faulted(t, check(t, files(b)), verify.FaultCover)
	})
	t.Run("an overlap", func(t *testing.T) {
		b := newBook(t, vorSeed)
		b.add(s.segment(s.lines, 1, 3), s.segment(s.lines, 3, s.last))
		faulted(t, check(t, files(b)), verify.FaultCover)
	})
	t.Run("not to the end", func(t *testing.T) {
		b := newBook(t, vorSeed)
		b.add(s.segment(s.lines, 1, s.last-1))
		faulted(t, check(t, files(b)), verify.FaultCount)
	})
	t.Run("another head", func(t *testing.T) {
		b := newBook(t, vorSeed)
		b.add(entry(text("kind", "segment"), text("device_id", device), text("stream", s.run), whole("first", 1), whole("last", s.last),
			text("head", record.HashOf([]byte("other")).String())))
		faulted(t, check(t, files(b)), verify.FaultHead)
	})
	t.Run("a block that names another before it", func(t *testing.T) {
		b := newBook(t, vorSeed)
		b.change = func(n int64, m map[string]record.Value) {
			if n == 3 {
				m["prev"] = record.TextValue(record.HashOf([]byte("other")).String())
			}
		}
		b.add(s.segment(s.lines, 1, 2))
		b.add(s.segment(s.lines, 3, s.last))
		faulted(t, check(t, files(b)), verify.FaultChain)
	})
	t.Run("a time that goes back", func(t *testing.T) {
		b := newBook(t, vorSeed)
		b.add(s.segment(s.lines, 1, 2))
		b.change = func(_ int64, m map[string]record.Value) { m["at"] = record.WholeValue(begun.UnixMicro()) }
		b.add(s.segment(s.lines, 3, s.last))
		faulted(t, check(t, files(b)), verify.FaultChain)
	})
	t.Run("the keys of the run file are not the given ones", func(t *testing.T) {
		b := newBook(t, vorSeed)
		b.add(s.segment(s.lines, 1, s.last))
		in := files(b)
		in.SenderKeys = in.SenderKeys[:1]
		faulted(t, check(t, in), verify.FaultKeys)
	})
}

func TestRun_WhatIsSaidAndIsNoFault(t *testing.T) {
	s := newSending(t, true)
	b := newBook(t, vorSeed)
	b.add(s.segment(s.lines, 1, s.last), entry(text("kind", "witness"), text("of", "somebody")),
		entry(text("kind", "fork"), text("device_id", device), text("stream", s.run), whole("seq", 2)),
		// A member that this version does not know.
		entry(text("kind", "idle"), text("new", "member")))
	r := check(t, verify.RunFiles{Run: s.file(t, s.lines), Evidence: b.evidence(device, s.run).bytes(t), SenderKeys: idsOf(s.d.Signers),
		VorKeys: idsOf(b.sign)})
	require.Equal(t, verify.Proven, r.State, r.Verdict())
	require.Contains(t, r.Said, `entries of the kind "witness", which this version does not know: 1`)
	require.Contains(t, r.Said, "block 2 of 2027-01-02 10:02:00 UTC: device "+device+" showed another record 2 of the stream "+s.run+
		" than the one that is held")
}

func TestRun_AFirstPartThatEnded(t *testing.T) {
	s := newSending(t, true)
	b := newBook(t, vorSeed)
	b.add(s.segment(s.lines, 1, 2))
	b.add(s.segment(s.lines, 3, s.last))
	b.add(entry(text("kind", "tombstone"), text("device_id", device), text("stream", s.run), whole("first", 1), whole("last", 2),
		text("cause", "retention"), record.Field("by", entry(text("kind", "system")))))
	r := check(t, verify.RunFiles{Run: s.file(t, s.lines), Evidence: b.evidence(device, s.run).bytes(t), SenderKeys: idsOf(s.d.Signers),
		VorKeys: idsOf(b.sign)})
	faulted(t, r, verify.FaultEnded)
	require.Contains(t, r.Said, "records 1 to 2 ended by retention on 2027-01-02 10:04:00 UTC (stream "+s.run+" of device "+device+", block 4)")
}

func TestRun_AFileThatCannotBeRead(t *testing.T) {
	_, _, in := exported(t, true)
	for name, files := range map[string]verify.RunFiles{
		"no run file":         {Run: []byte("nothing"), Evidence: in.Evidence},
		"no evidence":         {Run: in.Run, Evidence: []byte("{}\n")},
		"a line too long":     {Run: in.Run, Evidence: append(make([]byte, verify.MaxLine+1), in.Evidence...)},
		"a run line too long": {Run: append(make([]byte, verify.MaxLine+1), in.Run...), Evidence: in.Evidence},
	} {
		_, err := verify.CheckRun(files)
		require.ErrorIs(t, err, verify.ErrForm, name)
	}
}

// statement is a key statement for new keys, signed by these signers.
func statement(t *testing.T, keys []record.Signer, by ...record.Signer) string {
	t.Helper()
	signed, err := record.Sign(record.PrefixKeyChange, entry(text("audience", origin), text("device_id", device),
		record.Field("keys", keysValue(keys)), text("nonce", "bm9uY2U="), record.Field("previous", record.ArrayValue()),
		text("schema", "aviary-key-change/v1"), whole("ts", begun.UnixMicro())), by...)
	require.NoError(t, err)
	return base64.StdEncoding.EncodeToString(signed)
}

func TestRun_KeysThatAStatementJoins(t *testing.T) {
	d := apitest.NewSender(t, device, senderSeed)
	old, next := d.Signers, apitest.SignersOf(t, 7)
	s := &sending{d: d, run: d.NewRun(t)}
	d.Add(t, s.run, 2)
	d.Seal(t, s.run)
	// The sender goes on with new keys.
	d.Signers = next
	d.Add(t, s.run, 2)
	s.last = d.End(t, s.run)
	s.read(t)
	both := append(append([]record.Signer{}, old...), next...)
	var keys []record.PublicKey
	for _, signer := range both {
		keys = append(keys, signer.Public())
	}
	s.held.Keys = record.KeysOf(keys...)
	run := s.file(t, s.lines, both...)
	joins := func(by ...record.Signer) record.Value {
		return entry(text("kind", "sender"), text("act", "approved"), text("device_id", device), record.Field("keys", keysValue(next)),
			text("statement", statement(t, next, by...)))
	}
	check := func(e ...record.Value) verify.Report {
		t.Helper()
		b := newBook(t, vorSeed)
		// The enrolment brought the first keys into the ledger.
		b.add(entry(text("kind", "sender"), text("act", "enrolled"), text("device_id", device), record.Field("keys", keysValue(old)),
			text("statement", statement(t, old, old...))))
		b.add(append(e, s.segment(s.lines, 1, s.last))...)
		r, err := verify.CheckRun(verify.RunFiles{Run: run, Evidence: b.evidence(device, s.run).bytes(t), SenderKeys: idsOf(old),
			VorKeys: idsOf(b.sign)})
		require.NoError(t, err)
		return r
	}
	// The old keys and the new ones signed the statement: the new keys are the sender's too.
	r := check(joins(both...))
	require.Equal(t, verify.Proven, r.State, r.Verdict())
	// Without a statement, with one that only the new keys signed, and with one of another device, they are not.
	faulted(t, check(), verify.FaultKeys)
	faulted(t, check(joins(next...)), verify.FaultKeys)
	faulted(t, check(entry(text("kind", "sender"), text("act", "approved"), text("device_id", "0192f0c4-0000-7000-8000-00000000000a"),
		record.Field("keys", keysValue(next)), text("statement", statement(t, next, both...)))), verify.FaultKeys)
}
