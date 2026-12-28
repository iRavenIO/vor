package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/blob"
)

// rules is a bucket that keeps versions, or that writes over an object.
type rules struct {
	kept, overwrites  bool
	err, putErr, left error
	objects           map[string]bool
	puts              int
}

func (r *rules) Versions(context.Context) (bool, error) { return r.kept, r.err }

func (r *rules) PutIfAbsent(_ context.Context, key string, _ io.Reader, _ int64) (bool, error) {
	r.puts++
	wrote := !r.objects[key] || r.overwrites
	if r.objects == nil {
		r.objects = map[string]bool{}
	}
	r.objects[key] = true
	return wrote && r.putErr == nil, r.putErr
}

func (r *rules) Delete(ctx context.Context, key string) error {
	if err := errors.Join(ctx.Err(), r.left); err != nil {
		return err
	}
	delete(r.objects, key)
	return nil
}

func TestCheckBucket(t *testing.T) {
	good := &rules{}
	require.NoError(t, checkBucket(t.Context(), good, "a"))
	require.Equal(t, 2, good.puts)
	require.Empty(t, good.objects)

	kept := &rules{kept: true}
	require.ErrorIs(t, checkBucket(t.Context(), kept, "a"), errVersions)
	require.Zero(t, kept.puts)

	over := &rules{overwrites: true}
	require.ErrorIs(t, checkBucket(t.Context(), over, "a"), errOverwrites)
	require.Empty(t, over.objects)
	over.left = errors.New("no removal")
	require.ErrorIs(t, checkBucket(t.Context(), over, "a"), errOverwrites, "the rule is told also when the probe stays")

	away := errors.New("no answer")
	stored := &rules{putErr: away}
	for _, r := range []*rules{{err: away}, stored} {
		err := checkBucket(t.Context(), r, "a")
		require.ErrorIs(t, err, away)
		require.False(t, broken(err))
	}
	require.Empty(t, stored.objects, "a write whose answer was lost leaves nothing behind")

	// Nobody waits any more, and the probe is removed all the same.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	ended := &rules{putErr: context.Canceled}
	require.ErrorIs(t, checkBucket(ctx, ended, "a"), context.Canceled)
	require.Empty(t, ended.objects)

	// A probe that stays is no fault of the store, and there is never more than one.
	stays := &rules{left: away}
	for range 3 {
		err := checkBucket(t.Context(), stays, "a")
		require.ErrorIs(t, err, away)
		require.False(t, broken(err))
	}
	require.Len(t, stays.objects, 1)
	stays.left = nil
	require.NoError(t, checkBucket(t.Context(), stays, "a"))
	require.Empty(t, stays.objects)
}

// A store that does not know the condition says so with 501.
func TestCheckBucket_AStoreWithoutTheCondition(t *testing.T) {
	store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			w.WriteHeader(http.StatusNotImplemented)
		case http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		default:
			_, _ = io.WriteString(w, `<VersioningConfiguration/>`)
		}
	}))
	defer store.Close()
	s, err := blob.Open(blob.Config{Endpoint: store.URL, Region: "north", Bucket: "north", AccessKey: "a", SecretKey: "b",
		Tenant: "tnt_01kdhs8c4e2v7m9qxw3tzr5b6n", Product: product})
	require.NoError(t, err)
	require.ErrorIs(t, checkBucket(t.Context(), s, "a"), errOverwrites)
}

func TestAreas_TheStartWaitsForBoth(t *testing.T) {
	away := errors.New("no answer")
	answers := []error{away, away, nil}
	o := &areas{open: func(context.Context) (map[area]*blob.Store, error) {
		err := answers[0]
		answers = answers[1:]
		return map[area]*blob.Store{}, err
	}}
	waits := 0
	at := make(chan time.Time)
	close(at)
	again := func() <-chan time.Time { waits++; return at }
	require.NoError(t, o.checked(t.Context(), again))
	require.Equal(t, 2, waits)

	for _, rule := range []error{errVersions, errOverwrites} {
		o.forget()
		answers = []error{away, fmt.Errorf("the working area: %w", rule)}
		require.ErrorIs(t, o.checked(t.Context(), again), rule)
	}

	o.forget()
	ctx, cancel := context.WithCancel(t.Context())
	answers = []error{away}
	require.NoError(t, o.checked(ctx, func() <-chan time.Time { cancel(); return nil }))
}

func TestBucket_OfEachArea(t *testing.T) {
	values := map[string]string{objectStore + "bucket": "north"}
	text := func(name string) string { return values[name] }
	require.Equal(t, "north", bucket(text, sealed))
	require.Equal(t, "north", bucket(text, working))
	values[sealedBucket] = "south"
	require.Equal(t, "south", bucket(text, sealed))
	require.Equal(t, "north", bucket(text, working))
}

// A store that does not answer must not hold up the settings, and what was opened before a change is not used after it.
func TestObjects_AChangeWhileTheStoreIsOpened(t *testing.T) {
	first, second := &blob.Store{}, &blob.Store{}
	asked, answer := make(chan struct{}), make(chan *blob.Store)
	both := &areas{open: func(context.Context) (map[area]*blob.Store, error) {
		asked <- struct{}{}
		return map[area]*blob.Store{sealed: <-answer}, nil
	}}
	o := both.of(sealed)
	got := make(chan *blob.Store)
	go func() {
		s, _ := o.store(context.Background())
		got <- s
	}()
	<-asked
	o.forget()
	answer <- first
	<-asked
	answer <- second
	require.Same(t, second, <-got)
	again, err := o.store(t.Context())
	require.NoError(t, err)
	require.Same(t, second, again)
}

// When one area breaks a rule after a change, the other is not written to either.
func TestObjects_AChangeToABucketWithVersions(t *testing.T) {
	kept := false
	both := &areas{open: func(ctx context.Context) (map[area]*blob.Store, error) {
		return map[area]*blob.Store{sealed: {}, working: {}}, checkBucket(ctx, &rules{kept: kept}, "a")
	}}
	o := both.of(sealed)
	_, err := o.store(t.Context())
	require.NoError(t, err)
	kept = true
	_, err = o.store(t.Context())
	require.NoError(t, err, "nobody said that the settings changed")
	o.forget()
	for _, a := range []area{sealed, working} {
		_, err = both.of(a).PutIfAbsent(t.Context(), "ledger/a", nil, 0)
		require.ErrorIs(t, err, errVersions)
		_, err = both.of(a).Get(t.Context(), "ledger/a")
		require.ErrorIs(t, err, errVersions)
	}
}
