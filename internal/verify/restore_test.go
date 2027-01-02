package verify_test

import (
	"crypto/sha512"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/verify"
)

func digest(data []byte) string {
	sum := sha512.Sum384(data)
	return record.Hash(sum).String()
}

// cutTo gives the book after an older copy was put back: the blocks above n are gone, junk objects stand in their place,
// and the next block accepts the restore and names them.
func (b *book) cutTo(n int, epoch int64, junk ...[]byte) *book {
	b.t.Helper()
	out := &book{t: b.t, sign: b.sign, at: b.at, pages: slices.Clone(b.pages[:n])}
	last := b.pages[len(b.pages)-1]
	from := int64(n + len(junk) + 1)
	var skipped []record.Value
	for i, data := range junk {
		skipped = append(skipped, entry(whole("n", int64(n+i+1)), text("digest", digest(data))))
	}
	line, err := entry(text("kind", "epoch"), text("reason", "restored"), record.Field("keys", keysValue(b.sign)),
		record.Field("previous", record.ArrayValue()), whole("from", from), record.Field("skipped", record.ArrayValue(skipped...)),
		record.Field("behind", record.ArrayValue(entry(whole("epoch", 1), whole("n", int64(len(b.pages))), text("hash", last.hash.String()))))).Canonical()
	require.NoError(b.t, err)
	out.change = func(_ int64, m map[string]record.Value) { m["epoch"] = record.WholeValue(epoch) }
	signed, hash := out.header(from, out.pages[n-1].hash, [][]byte{line})
	for _, data := range junk {
		out.pages = append(out.pages, page{signed: data})
	}
	out.pages = append(out.pages, page{signed: signed, hash: hash, lines: [][]byte{line}})
	return out
}

// objects gives the objects of the ledger. An object that is no block has only its bytes.
func (b *book) objects() [][]byte {
	out := b.files()
	for i, p := range b.pages {
		if p.lines == nil {
			out[i] = p.signed
		}
	}
	return out
}

// shownPage gives the blocks as the read route gives them with their entries.
func (b *book) shownPage(t *testing.T, from int) []byte {
	t.Helper()
	all := b.evidence(device, stream).blocks
	page, err := json.Marshal(map[string]any{"blocks": all[from-1:]})
	require.NoError(t, err)
	return page
}

func four(t *testing.T) *book {
	b := newBook(t, vorSeed)
	for range 3 {
		b.add(entry(text("kind", "idle")))
	}
	return b
}

func TestLedger_ARestore(t *testing.T) {
	check := func(files [][]byte, b *book) verify.Report {
		t.Helper()
		r, err := verify.CheckLedger(files, idsOf(b.sign), nil)
		require.NoError(t, err)
		return r
	}
	b := four(t)
	t.Run("nothing was passed", func(t *testing.T) {
		after := b.cutTo(2, 2)
		after.add(entry(text("kind", "idle")))
		r := check(after.objects(), b)
		require.Equal(t, verify.Proven, r.State, r.Verdict())
		said := strings.Join(r.Said, "\n")
		require.Contains(t, said, "block 3 accepted a restore and began epoch 2: what the ledger held after block 2 before that is given up")
		require.Contains(t, said, "a later block was known then: block 4 of epoch 1, "+b.pages[3].hash.String())
	})
	t.Run("two objects were passed", func(t *testing.T) {
		// The second one is a true block in a place where it is none.
		junk := [][]byte{[]byte("no block"), b.files()[1]}
		after := b.cutTo(2, 2, junk...)
		after.add(entry(text("kind", "idle")))
		files := after.objects()
		r := check(files, b)
		require.Equal(t, verify.Proven, r.State, r.Verdict())
		require.Contains(t, strings.Join(r.Said, "\n"), "object 4 is no block and was passed ("+digest(junk[1])+"): a real block may have stood there")
		require.EqualValues(t, 4, r.Records)

		changed := slices.Clone(files)
		changed[2] = []byte("another")
		faulted(t, check(changed, b), verify.FaultChain)
		faulted(t, check(slices.Delete(slices.Clone(files), 2, 3), b), verify.FaultChain)
		// The same gap without the word of a restore.
		faulted(t, check(files[:4], b), verify.FaultChain)
		faulted(t, check([][]byte{b.files()[0], []byte("no block"), b.files()[2]}, b), verify.FaultChain)
	})
	t.Run("a second restore", func(t *testing.T) {
		after := b.cutTo(3, 2, []byte("x")).cutTo(2, 3)
		r := check(after.objects(), b)
		require.Equal(t, verify.Proven, r.State, r.Verdict())
		// An epoch is not begun twice.
		faulted(t, check(b.cutTo(3, 1).objects(), b), verify.FaultChain)
	})
	t.Run("an epoch that nothing begins", func(t *testing.T) {
		other := newBook(t, vorSeed)
		other.change = func(_ int64, m map[string]record.Value) { m["epoch"] = record.WholeValue(2) }
		other.add(entry(text("kind", "idle")))
		faulted(t, check(other.files(), other), verify.FaultReceipt)
	})
}

func TestHeads_OfTwoEpochs(t *testing.T) {
	b := four(t)
	after := b.cutTo(2, 2, []byte("no block"))
	after.add(entry(text("kind", "idle")))
	heads := func(a, c, between []byte) verify.Report {
		t.Helper()
		r, err := verify.CheckHeads(a, c, between)
		require.NoError(t, err)
		return r
	}
	proof := after.shownPage(t, 4)
	for _, n := range []int{3, 4} {
		// Block 4 is above the beginning of epoch 2, and number 3 is one that the restore passed.
		for _, r := range []verify.Report{heads(b.pages[n-1].signed, after.pages[4].signed, proof), heads(after.pages[3].signed, b.pages[n-1].signed, proof)} {
			require.Equal(t, verify.Lost, r.State, r.Verdict())
			require.Equal(t, 3, r.Exit())
			require.Equal(t, "lost in a restore that the ledger names, signatures not checked", r.Verdict())
			require.Contains(t, strings.Join(r.Said, "\n"), "was lost in the restore that block 4 accepted")
			require.Contains(t, strings.Join(r.Said, "\n"), "object 3 is no block and was passed")
		}
	}
	// What lies below the restore is still on the chain, over the number that was passed.
	r := heads(b.pages[1].signed, after.pages[4].signed, proof)
	require.Equal(t, verify.Connected, r.State, r.Verdict())

	// Without the entry nothing shows that a restore was accepted, and it is not called a split.
	for _, between := range [][]byte{nil, after.pages[3].signed} {
		r := heads(b.pages[3].signed, after.pages[4].signed, between)
		faulted(t, r, verify.FaultChain)
		require.Contains(t, strings.Join(r.Said, "\n"), "give the block that began the later epoch")
	}
	r = heads(b.pages[3].signed, after.pages[3].signed, nil)
	faulted(t, r, verify.FaultChain)

	// The restore of another ledger does not join the newer header.
	other := newBook(t, vorSeed+1)
	for range 3 {
		other.add(entry(text("kind", "idle")))
	}
	faulted(t, heads(b.pages[3].signed, after.pages[4].signed, other.cutTo(2, 2).shownPage(t, 3)), verify.FaultChain)
	// Entries that are not those of the header are refused.
	page := strings.Replace(string(proof), "restored", "restores", 1)
	_, err := verify.CheckHeads(b.pages[3].signed, after.pages[4].signed, []byte(page))
	require.ErrorIs(t, err, verify.ErrForm)
}
