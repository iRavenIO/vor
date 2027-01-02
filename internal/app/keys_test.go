package app

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/domain"
)

func TestNewPrivate_IsAKeyThatRecordReads(t *testing.T) {
	for alg, length := range map[string]int{record.AlgMLDSA87: 32, record.AlgECDSAP384: 48} {
		one, err := newPrivate(alg)
		require.NoError(t, err)
		require.Len(t, one, length)
		two, err := newPrivate(alg)
		require.NoError(t, err)
		require.NotEqual(t, one, two)
		signer, err := record.NewSigner(alg, one)
		require.NoError(t, err)
		require.Equal(t, alg, signer.Public().Algorithm())
	}
}

func TestPlace_NamesTheLedgerTheEpochAndTheAlgorithm(t *testing.T) {
	require.Equal(t, "vor_receipt_key/tnt_one/7/ml-dsa-87/sealed_private", place("tnt_one", domain.ReceiptKey{Epoch: 7, Alg: record.AlgMLDSA87}))
}

// An epoch without a pair of its own has that of the newest epoch before it.
func TestKeysAt(t *testing.T) {
	made := func(epoch int64, seed byte) domain.ReceiptKey {
		s, err := record.NewSigner(record.AlgMLDSA87, bytes.Repeat([]byte{seed}, 32))
		require.NoError(t, err)
		return domain.ReceiptKey{Epoch: epoch, Alg: record.AlgMLDSA87, KeyID: s.Public().ID(), PublicKey: s.Public().Raw()}
	}
	one, four := made(1, 1), made(4, 2)
	for epoch, want := range map[int64]string{0: "", 1: one.KeyID, 3: one.KeyID, 4: four.KeyID, 9: four.KeyID} {
		keys, err := keysAt([]domain.ReceiptKey{one, four}, epoch)
		require.NoError(t, err)
		for _, k := range []domain.ReceiptKey{one, four} {
			_, there := keys[k.KeyID]
			require.Equal(t, want == k.KeyID, there, epoch)
		}
	}
}
