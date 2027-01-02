package ledger

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/apitest"
	"github.com/iRavenIO/vor/internal/verify"
)

// ringed gives the options of a copy whose keys are those of a ring, and the ring.
func (w *world) ringed(e *elsewhere) (Options, *apitest.Ring) {
	ring := apitest.NewRing(w.t, w.sign, 11)
	o := w.copyOf(e)
	o.Keys, o.Before, o.Pairs = ring.Keys, ring.Before, ring
	return o, ring
}

func idsOf(t *testing.T, o Options, epoch int64) (out []string) {
	t.Helper()
	signers, err := o.Pairs.Open(t.Context(), epoch)
	require.NoError(t, err)
	for _, s := range signers {
		out = append(out, s.Public().ID())
	}
	return out
}

// signedBy gives the ids of the keys that signed a header.
func signedBy(t *testing.T, signed []byte) (out []string) {
	t.Helper()
	v, err := record.Parse(signed, record.MaxLine)
	require.NoError(t, err)
	for _, one := range v.Get("signatures").Items() {
		id, _ := one.Get("key_id").Text()
		out = append(out, id)
	}
	return out
}

func (w *world) objects() (out [][]byte) {
	for n := int64(1); w.store.at(Key(n)) != nil; n++ {
		out = append(out, w.store.at(Key(n)))
	}
	return out
}

// New keys by routine or after a theft: one block has the signatures of both pairs, every copy then signs with the new one,
// and a block of the old keys alone stops the ledger.
func TestRenew_TheOldKeysVouchForTheNew(t *testing.T) {
	for _, reason := range []string{Changed, Stolen} {
		t.Run(reason, func(t *testing.T) {
			w := newWorld(t)
			o, _ := w.ringed(&elsewhere{})
			one, two := run(t, New(o)), run(t, New(o))
			w.append(t, one, "a")
			w.append(t, two, "b")
			b, err := one.Renew(t.Context(), reason, owner(), note("c"))
			require.NoError(t, err)
			require.Equal(t, [2]int64{2, 4}, [2]int64{b.Epoch, b.N})
			require.Len(t, b.Entries, 2)
			old, fresh := idsOf(t, o, 1), idsOf(t, o, 2)
			require.NotEqual(t, old, fresh)
			require.ElementsMatch(t, append(append([]string{}, old...), fresh...), signedBy(t, b.Signed))
			ref, _ := b.Entries[0].Value.Get("by").Get("ref").Text()
			require.NotEmpty(t, ref)
			require.True(t, b.Entries[0].Known())

			// A copy that did not make the keys signs with them.
			require.ElementsMatch(t, fresh, signedBy(t, w.append(t, two, "d").Header))
			_, err = one.Renew(t.Context(), Lost, owner())
			require.ErrorIs(t, err, ErrKeysOpen)
			last := two.hash
			r, err := verify.CheckLedger(w.objects(), fresh, nil)
			require.NoError(t, err)
			require.Equal(t, verify.Proven, r.State, r.Verdict())
			r, err = verify.CheckLedger(w.objects(), old, nil)
			require.NoError(t, err)
			require.Equal(t, verify.Fault, r.State)

			// Who has the old keys and can write to the store makes no block that counts, of the old epoch or of a new one.
			for _, epoch := range []int64{1, 2, 3} {
				entry := note("e")
				if epoch == 3 {
					thief := apitest.SignersOf(t, 91)
					made, err := renewedEntry(Changed, thief, fresh, 6, owner())
					require.NoError(t, err)
					entry = made.Value
				}
				e, err := NewEntry(entry)
				require.NoError(t, err)
				none, err := noSenders(nil)
				require.NoError(t, err)
				data, err := seal(Header{At: w.clock.Now().UnixMicro(), Epoch: epoch, N: 6, Origin: o.Origin, Prev: last, Senders: none, Tenant: o.Tenant},
					[]Entry{e}, w.sign)
				require.NoError(t, err)
				w.store.set(Key(6), data)
				for _, l := range []*Ledger{one, two, run(t, New(o))} {
					_, err := l.Append(t.Context(), note("f"))
					require.ErrorIs(t, err, ErrBehind, epoch)
				}
				w.store.set(Key(6), nil)
			}
		})
	}
}

// With keys that do not open nothing is written, until an owner says that they are lost. A copy that cannot open the keys of
// such a block does not take it.
func TestRenew_LostKeys(t *testing.T) {
	w := newWorld(t)
	o, ring := w.ringed(&elsewhere{})
	w.append(t, run(t, New(o)), "a")
	ring.Close(1, ErrKeysClosed)
	l := run(t, New(o))
	_, err := l.Append(t.Context(), note("b"))
	require.ErrorIs(t, err, ErrKeysClosed)
	for _, reason := range []string{Changed, Stolen} {
		_, err = l.Renew(t.Context(), reason, owner())
		require.ErrorIs(t, err, ErrKeysClosed)
	}
	// A key service that is away says nothing of whether the keys are lost.
	away := errors.New("away")
	ring.Close(1, away)
	_, err = l.Renew(t.Context(), Lost, owner())
	require.ErrorIs(t, err, away)
	require.Equal(t, 2, w.store.count())

	ring.Close(1, ErrKeysClosed)
	b, err := l.Renew(t.Context(), Lost, owner())
	require.NoError(t, err)
	fresh := idsOf(t, o, 2)
	require.ElementsMatch(t, fresh, signedBy(t, b.Signed))
	w.append(t, l, "c")
	r, err := verify.CheckLedger(w.objects(), fresh, nil)
	require.NoError(t, err)
	require.Equal(t, verify.Proven, r.State, r.Verdict())

	// The new keys are lost in their turn. A copy that starts then gets past the first block that says so, and an owner past both.
	ring.Close(2, ErrKeysClosed)
	late := run(t, New(o))
	_, err = late.Append(t.Context(), note("d"))
	require.ErrorIs(t, err, ErrKeysClosed)
	require.Equal(t, 4, w.store.count())
	_, err = late.Renew(t.Context(), Lost, owner())
	require.NoError(t, err)
	w.append(t, run(t, New(o)), "e")
	r, err = verify.CheckLedger(w.objects(), idsOf(t, o, 3), nil)
	require.NoError(t, err)
	require.Equal(t, verify.Proven, r.State, r.Verdict())
}

// A lost block whose keys no copy took yet and that do not open is not taken.
func TestRenew_ALostBlockThatNobodyTook(t *testing.T) {
	w := newWorld(t)
	o, ring := w.ringed(&elsewhere{})
	one := run(t, New(o))
	w.append(t, one, "a")
	_, made, err := ring.Make(t.Context(), 2)
	require.NoError(t, err)
	e, err := renewedEntry(Lost, made, idsOf(t, o, 1), 3, owner())
	require.NoError(t, err)
	none, err := noSenders(nil)
	require.NoError(t, err)
	data, err := seal(Header{At: w.clock.Now().UnixMicro(), Epoch: 2, N: 3, Origin: o.Origin, Prev: one.hash, Senders: none, Tenant: o.Tenant}, []Entry{e}, made)
	require.NoError(t, err)
	w.store.set(Key(3), data)
	ring.Close(2, ErrKeysClosed)
	l := run(t, New(o))
	_, err = l.Append(t.Context(), note("b"))
	require.ErrorIs(t, err, ErrKeysClosed)
	require.Equal(t, 3, w.store.count())
	ring.Close(2, nil)
	w.append(t, l, "b")
}

// Somebody who can write to the store alone makes a block that says that the keys were lost. Every copy stops.
func TestRenew_ALostBlockByHand(t *testing.T) {
	w := newWorld(t)
	o, _ := w.ringed(&elsewhere{})
	one, two := run(t, New(o)), run(t, New(o))
	w.append(t, one, "a")
	require.NoError(t, two.Follow(t.Context()))
	thief := apitest.SignersOf(t, 91)
	e, err := renewedEntry(Lost, thief, idsOf(t, o, 1), 3, owner())
	require.NoError(t, err)
	none, err := noSenders(nil)
	require.NoError(t, err)
	data, err := seal(Header{At: w.clock.Now().UnixMicro(), Epoch: 2, N: 3, Origin: o.Origin, Prev: one.hash, Senders: none, Tenant: o.Tenant}, []Entry{e}, thief)
	require.NoError(t, err)
	w.store.set(Key(3), data)
	for _, l := range []*Ledger{one, two, run(t, New(o))} {
		_, err := l.Append(t.Context(), note("b"))
		require.ErrorIs(t, err, ErrBehind)
	}
}

// A copy ends after it made a pair and before it wrote the block. The pair is taken the next time, and a restore that comes
// first uses neither the pair nor its epoch.
func TestRenew_APairThatNoBlockBegan(t *testing.T) {
	for _, restored := range []bool{false, true} {
		w, e := newWorld(t), &elsewhere{}
		o, ring := w.ringed(e)
		l := run(t, New(o))
		w.append(t, l, "a")
		w.append(t, l, "b")
		_, waits, err := ring.Make(t.Context(), 2)
		require.NoError(t, err)
		old := idsOf(t, o, 1)
		require.ElementsMatch(t, old, signedBy(t, w.append(t, l, "c").Header))
		want := int64(2)
		if restored {
			w.cutTo(2)
			r, err := run(t, New(o)).Restore(t.Context(), owner())
			require.NoError(t, err)
			require.EqualValues(t, 3, r.Epoch)
			require.ElementsMatch(t, old, signedBy(t, r.Signed))
			want = 4
		}
		next := run(t, New(o))
		b, err := next.Renew(t.Context(), Changed, owner())
		require.NoError(t, err)
		require.Equal(t, want, b.Epoch)
		if !restored {
			require.Contains(t, signedBy(t, b.Signed), waits[0].Public().ID())
		}
		w.append(t, next, "d")
		r, err := verify.CheckLedger(w.objects(), idsOf(t, o, want), nil)
		require.NoError(t, err)
		require.Equal(t, verify.Proven, r.State, r.Verdict())
	}
}

// The store loses the block that brought new keys. The restore is signed with the new keys all the same: the old ones may be
// with a thief.
func TestRenew_TheBlockIsLost(t *testing.T) {
	w := newWorld(t)
	o, _ := w.ringed(&elsewhere{})
	l := run(t, New(o))
	w.append(t, l, "a")
	_, err := l.Renew(t.Context(), Stolen, owner())
	require.NoError(t, err)
	w.cutTo(2)
	r, err := run(t, New(o)).Restore(t.Context(), owner())
	require.NoError(t, err)
	require.EqualValues(t, 3, r.Epoch)
	fresh := idsOf(t, o, 2)
	require.ElementsMatch(t, fresh, signedBy(t, r.Signed))
	next := run(t, New(o))
	w.append(t, next, "b")
	report, err := verify.CheckLedger(w.objects(), fresh, nil)
	require.NoError(t, err)
	require.Equal(t, verify.Proven, report.State, report.Verdict())
}

// A header that the keys signed before they were stolen stops nothing and is counted, also one of an epoch that a restore
// ended and that had the same keys.
func TestKnown_AHeaderOfStolenKeys(t *testing.T) {
	for _, restored := range []bool{false, true} {
		w := newWorld(t)
		o, _ := w.ringed(&elsewhere{})
		l := run(t, New(o))
		w.append(t, l, "a")
		if restored {
			w.append(t, l, "g")
			w.cutTo(2)
			_, err := run(t, New(o)).Restore(t.Context(), owner())
			require.NoError(t, err)
			l = run(t, New(o))
			w.append(t, l, "b")
		}
		_, err := l.Renew(t.Context(), Stolen, owner())
		require.NoError(t, err)
		e, err := NewEntry(note("x"))
		require.NoError(t, err)
		data, err := seal(Header{At: 1, Epoch: 1, N: 2, Origin: o.Origin, Tenant: o.Tenant}, []Entry{e}, w.sign)
		require.NoError(t, err)
		signed, _, err := firstLine(data)
		require.NoError(t, err)
		require.NoError(t, l.Known(t.Context(), signed), restored)
		require.EqualValues(t, 1, l.Ignored())
		w.append(t, l, "c")
	}
}
