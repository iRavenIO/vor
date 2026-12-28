package app

import (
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
