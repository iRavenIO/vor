package ingest

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/ledger"
)

type renewer struct {
	reasons []string
	by      record.Value
	also    []record.Value
	err     error
}

func (r *renewer) Renew(_ context.Context, reason string, by record.Value, also ...record.Value) (*ledger.Block, error) {
	r.reasons, r.by, r.also = append(r.reasons, reason), by, also
	return nil, r.err
}

// What new keys cannot do has a code of its own, the block gets who asked for them, and another reason asks nothing.
func TestRenewKeys_WhatItAnswers(t *testing.T) {
	w := newWaiting(t)
	ref, other := ids.New("vp"), errors.New("away")
	for err, want := range map[error]string{ledger.ErrKeysOpen: "receipt_keys_open", ledger.ErrKeysNew: "receipt_keys_changed", other: "",
		ledger.ErrKeysClosed: "receipt_keys_closed"} {
		r := &renewer{err: err}
		w.c.Renewer, w.c.Introduced = r, introduced{ref}
		for _, reason := range []string{"", "first", "restored"} {
			_, got := w.c.RenewKeys(t.Context(), ben, reason)
			require.Error(t, got)
		}
		require.Empty(t, r.reasons)
		_, got := w.c.RenewKeys(t.Context(), ben, ledger.Stolen)
		if want == "" {
			require.ErrorIs(t, got, other)
		} else {
			require.Equal(t, want, codeOf(fault(t.Context(), got)))
		}
		require.Equal(t, []string{ledger.Stolen}, r.reasons)
		of, _ := r.by.Get("ref").Text()
		require.Equal(t, ref, of)
		require.Len(t, r.also, 1)
	}
}
