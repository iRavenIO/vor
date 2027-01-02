package ingest

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/persons"
	"github.com/stretchr/testify/require"
)

type againRows struct{ rows []domain.Deletion }

func (a *againRows) Again(context.Context) ([]domain.Deletion, error) {
	return slices.Clone(a.rows), nil
}

func (a *againRows) Done(_ context.Context, device, stream string) error {
	a.rows = slices.DeleteFunc(a.rows, func(d domain.Deletion) bool { return d.Device == device && d.Stream == stream })
	return nil
}

// A deletion that a restore gave up gets a new tombstone with the reason of the first time. One that the store knows nothing
// of is kept, and ends the stream when the sender sends it again. Until all were tried nothing is taken and no head told.
func TestAgain_ADeletionIsCarriedOutAgain(t *testing.T) {
	w := newWaiting(t)
	c, ctx := w.c, t.Context()
	run, last := w.sent(3)
	absent := w.d.NewRun(t)
	by, said, kept := ids.New("vp"), record.HashOf([]byte("the reason")).String(), ids.New("vnt")
	row := func(stream string) domain.Deletion {
		return domain.Deletion{Device: w.device, Stream: stream, Last: last, Cause: domain.CauseRequest, Said: said, Note: kept, By: by}
	}
	rows := &againRows{rows: []domain.Deletion{row(absent), row(run)}}
	c.Again = &Again{Rows: rows, End: c.EndAgain}
	_, _, _, err := c.Heads(ctx, ben, w.device, []string{run}, nil)
	require.ErrorIs(t, err, errNotReady)
	_, err = c.take(ctx, ben, Batch{}, new(string))
	require.ErrorIs(t, err, errNotReady)

	left, err := c.Again.Keep(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, left)
	require.True(t, c.Again.Ready())
	require.Equal(t, absent, rows.rows[0].Stream)
	stones := w.stones()
	require.Len(t, stones, 1)
	text := func(v record.Value, name string) string { s, _ := v.Get(name).Text(); return s }
	require.Equal(t, [5]string{run, domain.CauseRequest, said, kept, by}, [5]string{text(stones[0], "stream"), text(stones[0], "cause"),
		text(stones[0], "said"), text(stones[0], "note"), text(stones[0].Get("by"), "ref")})
	require.Empty(t, w.store.names("key/"+w.device+"/"+run+"/"))
	left, err = c.Again.Keep(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, left)
	require.Len(t, w.stones(), 1, "it is carried out once")
}

type accepter struct {
	by   record.Value
	also []record.Value
	err  error
}

func (a *accepter) Restore(_ context.Context, by record.Value, also ...record.Value) (*ledger.Restored, error) {
	a.by, a.also = by, also
	return nil, a.err
}

type introduced struct{ ref string }

func (i introduced) Introduce(context.Context, persons.Person) (string, record.Value, error) {
	return i.ref, record.TextValue("who " + i.ref), nil
}

// What a restore cannot do has a code of its own, and the block gets who asked for it.
func TestRestore_WhatItAnswers(t *testing.T) {
	w := newWaiting(t)
	ref, other := ids.New("vp"), errors.New("away")
	for err, want := range map[error]string{ledger.ErrWhole: "ledger_not_behind", ledger.ErrCannotPass: "ledger_damaged", other: ""} {
		a := &accepter{err: err}
		w.c.Accepter, w.c.Introduced = a, introduced{ref}
		_, got := w.c.Restore(t.Context(), ben)
		if want == "" {
			require.ErrorIs(t, got, other)
		} else {
			require.Equal(t, want, codeOf(got))
		}
		of, _ := a.by.Get("ref").Text()
		require.Equal(t, ref, of)
		require.Len(t, a.also, 1)
	}
}
