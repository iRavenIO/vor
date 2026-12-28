package app

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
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
