package verify_test

import (
	"bytes"
	"crypto/x509"
	"encoding/base64"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/stamp/stamptest"
	"github.com/iRavenIO/vor/internal/verify"
)

const ownClock = "time: by the installation's own clock"

// authority is one whose clock is that of the book.
func (b *book) authority() *stamptest.Authority {
	return stamptest.New(b.t, stamptest.ECDSA, func() time.Time { return b.at })
}

// stampOver is the entry of a token over block n of the book.
func (b *book) stampOver(a *stamptest.Authority, n int64) record.Value {
	hash := b.pages[n-1].hash
	return entry(text("kind", "timestamp"), whole("epoch", 1), whole("n", n), text("hash", hash.String()), text("form", "rfc3161"),
		text("token", base64.StdEncoding.EncodeToString(a.Token(b.t, hash[:], nil))), text("tsa", "sha384:"+record.DigestOf(a.Cert.Raw).SHA384))
}

// betweenStamps is a run whose receipts are in the blocks 5 and 7. Block 4 holds a time stamp over block 3, and block 9 one
// over block 8.
func betweenStamps(t *testing.T) (*sending, *book, *stamptest.Authority) {
	t.Helper()
	s, b := newSending(t, true), newBook(t, vorSeed)
	a := b.authority()
	b.add(b.stampOver(a, 1))
	b.add(entry(text("kind", "idle")))
	b.add(b.stampOver(a, 3))
	b.add(s.segment(s.lines, 1, 2))
	b.add(entry(text("kind", "idle")))
	b.add(s.segment(s.lines, 3, s.last))
	b.add(entry(text("kind", "idle")))
	b.add(b.stampOver(a, 8))
	b.add(b.stampOver(a, 9))
	return s, b, a
}

func (s *sending) against(t *testing.T, b *book, ev *evidence, authorities ...*x509.Certificate) verify.RunFiles {
	return verify.RunFiles{Run: s.file(t, s.lines), Evidence: ev.bytes(t), SenderKeys: idsOf(s.d.Signers), VorKeys: idsOf(b.sign), Authorities: authorities}
}

func TestStamps_ARunBetweenTwo(t *testing.T) {
	s, b, a := betweenStamps(t)
	// The newest before the first receipt, and the first after the last one.
	r := check(t, s.against(t, b, b.evidence(device, s.run), a.Root))
	require.Equal(t, verify.Proven, r.State, r.Verdict())
	require.Contains(t, r.Said, `held after 2027-01-02 10:03:00 UTC and before 2027-01-02 10:08:00 UTC, by "Test time stamps"`)
	require.NotContains(t, r.Said, ownClock)

	// Nobody gave a certificate: no time of an authority is claimed.
	r = check(t, s.against(t, b, b.evidence(device, s.run)))
	require.Equal(t, verify.Proven, r.State, r.Verdict())
	require.Contains(t, r.Said, ownClock)
	require.Contains(t, r.Said, "time stamps whose token was not checked, for want of a certificate or because this version does not know the form: 4")
	for _, line := range r.Said {
		require.NotContains(t, line, "held")
	}
}

func TestStamps_OnOneSideAlone(t *testing.T) {
	s, b, a := betweenStamps(t)
	ev := b.evidence(device, s.run)
	ev.blocks, ev.head = ev.blocks[:7], ev.blocks[6].Header
	require.Contains(t, check(t, s.against(t, b, ev, a.Root)).Said,
		`held after 2027-01-02 10:03:00 UTC, by "Test time stamps". Until when is known by the installation's own clock alone`)

	s, b = newSending(t, true), newBook(t, vorSeed)
	a = b.authority()
	b.add(s.segment(s.lines, 1, s.last))
	b.add(b.stampOver(a, 2))
	require.Contains(t, check(t, s.against(t, b, b.evidence(device, s.run), a.Root)).Said,
		`held before 2027-01-02 10:02:00 UTC, by "Test time stamps". Since when is known by the installation's own clock alone`)

	// There are certificates and no stamp.
	_, _, in := exported(t, true)
	in.Authorities = []*x509.Certificate{a.Root}
	require.Contains(t, check(t, in).Said, ownClock)
}

// Across a gap only the signatures of Vör give the order, and they are what a time stamp does not need to trust.
func TestStamps_AGapProvesNoTime(t *testing.T) {
	said := func(r verify.Report) string {
		t.Helper()
		require.Equal(t, verify.Proven, r.State, r.Verdict())
		for _, line := range r.Said {
			if bytes.HasPrefix([]byte(line), []byte("held")) || line == ownClock {
				return line
			}
		}
		return ""
	}
	apart := "time stamps that the headers shown do not join to the records without a gap: "
	for name, c := range map[string]struct {
		missing     int
		want, apart string
	}{
		"between the receipts": {6, ownClock, apart + "4. A full copy of the ledger joins them"},
		"before the later stamps": {8, `held after 2027-01-02 10:03:00 UTC, by "Test time stamps". Until when is known by the installation's own clock alone`,
			apart + "2. A full copy of the ledger joins them"},
	} {
		s, b, a := betweenStamps(t)
		ev := b.evidence(device, s.run)
		ev.blocks = append(ev.blocks[:c.missing-1:c.missing-1], ev.blocks[c.missing:]...)
		r := check(t, s.against(t, b, ev, a.Root))
		require.Equal(t, c.want, said(r), name)
		require.Contains(t, r.Said, c.apart, name)
	}
}

func TestStamps_Faults(t *testing.T) {
	other := newBook(t, 9).authority()
	for name, c := range map[string]struct {
		change  func(a *stamptest.Answer)
		members func(m map[string]record.Value)
		says    string
		// always is a fault without a certificate too.
		always bool
	}{
		"a changed signature":  {change: func(a *stamptest.Answer) { a.Damage = true }, says: "the signature does not hold"},
		"another imprint":      {change: func(a *stamptest.Answer) { a.Imprint = bytes.Repeat([]byte{1}, 48) }, says: "over another imprint"},
		"of another authority": {change: func(a *stamptest.Answer) { a.Signer = other }, says: "not under the given chain"},
		"no token":             {members: func(m map[string]record.Value) { m["token"] = record.TextValue("AAAA") }, says: "not a time stamp token"},
		"no base64":            {members: func(m map[string]record.Value) { m["token"] = record.TextValue("-") }, says: "no hash or no token", always: true},
		"over its own block":   {members: func(m map[string]record.Value) { m["n"] = record.WholeValue(3) }, says: "does not come before its own", always: true},
		"a hash of no block":   {members: func(m map[string]record.Value) { m["hash"] = record.TextValue(record.HashOf([]byte("x")).String()) }, says: "that no block before it has", always: true},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBook(t, vorSeed)
			a := b.authority()
			b.add(entry(text("kind", "idle")))
			a.Change = c.change
			is := b.stampOver(a, 2)
			if c.members != nil {
				m, list := map[string]record.Value{}, []record.Member{}
				for _, one := range is.Members() {
					m[one.Name] = one.Value
				}
				c.members(m)
				for _, one := range is.Members() {
					list = append(list, record.Field(one.Name, m[one.Name]))
				}
				is = entry(list...)
			}
			b.add(is)
			r, err := verify.CheckLedger(b.files(), idsOf(b.sign), nil, a.Root)
			require.NoError(t, err)
			faulted(t, r, verify.FaultStamp)
			require.Contains(t, r.Verdict(), "fault: stamp, block 3: ")
			require.Contains(t, r.Verdict(), c.says)
			r, err = verify.CheckLedger(b.files(), idsOf(b.sign), nil)
			require.NoError(t, err)
			if c.always {
				faulted(t, r, verify.FaultStamp)
			} else {
				require.Equal(t, verify.Proven, r.State)
				require.Contains(t, r.Said, ownClock)
			}
		})
	}
	// In a run a changed token is the same fault.
	s, b, a := betweenStamps(t)
	a.Change = func(is *stamptest.Answer) { is.Damage = true }
	b.add(b.stampOver(a, 10))
	faulted(t, check(t, s.against(t, b, b.evidence(device, s.run), a.Root)), verify.FaultStamp)
}

func TestStamps_OfALedger(t *testing.T) {
	_, b, a := betweenStamps(t)
	r, err := verify.CheckLedger(b.files(), idsOf(b.sign), nil, a.Root)
	require.NoError(t, err)
	require.Equal(t, verify.Proven, r.State, r.Verdict())
	require.Contains(t, r.Said, `4 time stamps hold: the blocks up to 9 were there before 2027-01-02 10:09:00 UTC, by "Test time stamps"`)

	// A certificate that has ended since was good at the time of the token.
	old := newBook(t, vorSeed)
	a = stamptest.NewWith(t, stamptest.RSA, func() time.Time { return old.at }, stamptest.Usage{Until: old.at.Add(time.Hour)})
	old.add(old.stampOver(a, 1))
	old.pass(48 * time.Hour)
	old.add(entry(text("kind", "idle")))
	r, err = verify.CheckLedger(old.files(), idsOf(old.sign), nil, a.Cert)
	require.NoError(t, err)
	require.Equal(t, verify.Proven, r.State, r.Verdict())
}

func TestStamp_TakenOut(t *testing.T) {
	_, b, a := betweenStamps(t)
	token, over, err := verify.Stamp(b.files(), 3)
	require.NoError(t, err)
	require.Equal(t, b.pages[2].hash, over)
	line, err := record.Read(b.pages[3].lines[0])
	require.NoError(t, err)
	want, _ := line.Get("token").Text()
	require.Equal(t, want, base64.StdEncoding.EncodeToString(token))

	_, _, err = verify.Stamp(b.files(), 2)
	require.ErrorContains(t, err, "no time stamp names block 2")
	_, _, err = verify.Stamp(b.files(), 99)
	require.ErrorContains(t, err, "the copy has no block 99")
	wrong := b.stampOver(a, 1)
	b.add(entry(append(wrong.Members()[:0:0], func() (out []record.Member) {
		for _, m := range wrong.Members() {
			if m.Name == "n" {
				m = whole("n", 2)
			}
			out = append(out, m)
		}
		return out
	}()...)...))
	_, _, err = verify.Stamp(b.files(), 2)
	require.ErrorContains(t, err, "is not over block 2")
}
