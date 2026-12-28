package app

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/blob"
)

type versions struct {
	kept bool
	err  error
}

func (v versions) Versions(context.Context) (bool, error) { return v.kept, v.err }

func TestRefuseVersions(t *testing.T) {
	require.NoError(t, refuseVersions(t.Context(), versions{}, "north"))
	err := refuseVersions(t.Context(), versions{kept: true}, "north")
	require.ErrorIs(t, err, errVersions)
	require.ErrorContains(t, err, `"north"`)
	away := errors.New("no answer")
	err = refuseVersions(t.Context(), versions{err: away}, "north")
	require.ErrorIs(t, err, away)
	require.NotErrorIs(t, err, errVersions)
}

// A store that does not answer must not hold up the settings, and what was opened before a change is not used after it.
func TestObjects_AChangeWhileTheStoreIsOpened(t *testing.T) {
	first, second := &blob.Store{}, &blob.Store{}
	asked, answer := make(chan struct{}), make(chan *blob.Store)
	o := &objects{open: func(context.Context) (*blob.Store, error) {
		asked <- struct{}{}
		return <-answer, nil
	}}
	got := make(chan *blob.Store)
	go func() {
		s, _ := o.now(context.Background())
		got <- s
	}()
	<-asked
	o.forget()
	answer <- first
	<-asked
	answer <- second
	require.Same(t, second, <-got)
	again, err := o.now(t.Context())
	require.NoError(t, err)
	require.Same(t, second, again)
}

func TestObjects_AChangeToABucketWithVersions(t *testing.T) {
	kept := false
	o := &objects{open: func(ctx context.Context) (*blob.Store, error) {
		return &blob.Store{}, refuseVersions(ctx, versions{kept: kept}, "north")
	}}
	_, err := o.now(t.Context())
	require.NoError(t, err)
	kept = true
	_, err = o.now(t.Context())
	require.NoError(t, err, "nobody said that the settings changed")
	o.forget()
	_, err = o.PutIfAbsent(t.Context(), "ledger/a", nil, 0)
	require.ErrorIs(t, err, errVersions)
	_, err = o.Get(t.Context(), "ledger/a")
	require.ErrorIs(t, err, errVersions)
}
