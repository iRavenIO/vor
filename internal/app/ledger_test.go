package app

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/logx"
)

// rules is a bucket that keeps versions, or that writes over an object.
type rules struct {
	kept, overwrites  bool
	err, putErr, left error
	objects           map[string]bool
	puts              int
	// late is a removal that the store still has to do. It does it after the next write of that name.
	late string
}

func (r *rules) Versions(context.Context) (bool, error) { return r.kept, r.err }

func (r *rules) PutIfAbsent(_ context.Context, key string, _ io.Reader, _ int64) (bool, error) {
	r.puts++
	wrote := !r.objects[key] || r.overwrites
	if r.objects == nil {
		r.objects = map[string]bool{}
	}
	if r.objects[key] = true; key == r.late {
		delete(r.objects, key)
		r.late = ""
	}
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

// A removal that the store does between the two writes looks as if the second one had written over the first.
func TestCheckBucket_ALateRemoval(t *testing.T) {
	r := &rules{late: "probe/a"}
	require.NoError(t, checkBucket(t.Context(), r, "a"))
	require.Equal(t, 4, r.puts, "the first check failed, and one with a fresh name passed")
	require.Empty(t, r.objects)
}

func TestAreas_OneCheckForAllWhoWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		checks, answer := 0, make(chan struct{})
		o := newAreas(func(context.Context) (map[area]*blob.Store, error) {
			checks++
			<-answer
			return map[area]*blob.Store{}, nil
		})
		var callers sync.WaitGroup
		for range 10 {
			callers.Go(func() {
				_, err := o.now(context.Background())
				assert.NoError(t, err)
			})
		}
		synctest.Wait() // one checks, and nine wait for it
		ended, stop := context.WithCancel(t.Context())
		stop()
		_, err := o.now(ended)
		require.ErrorIs(t, err, context.Canceled, "who gives up does not wait for the store")
		close(answer)
		callers.Wait()
		require.Equal(t, 1, checks)
	})
}

// A service that is not ready gets no request, so it must find its way back alone.
func TestAreas_ReadyOnlyWhileTheyPass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &program{service: ingest}
		require.False(t, p.storesOpen(), "before the settings are there")
		var fault error
		o := newAreas(func(context.Context) (map[area]*blob.Store, error) { return map[area]*blob.Store{}, fault })
		p.objects.Store(o)
		require.False(t, p.storesOpen(), "before the first check")
		again := func() <-chan time.Time { return time.After(checkEvery) }
		require.NoError(t, o.checked(t.Context(), again))
		require.True(t, p.storesOpen())

		ctx, stop := context.WithCancel(t.Context())
		var running sync.WaitGroup
		running.Go(func() { o.stayOpen(ctx, again) })
		fault = errVersions
		o.forget()
		require.False(t, p.storesOpen(), "at once")
		time.Sleep(3 * checkEvery)
		synctest.Wait()
		require.False(t, p.storesOpen())
		fault = nil
		time.Sleep(checkEvery)
		synctest.Wait()
		require.True(t, p.storesOpen())
		stop()
		running.Wait()
	})
}

// A store that takes connections and never answers must not hold up the setting that puts it right.
func TestAreas_ACheckEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		checks, silent := 0, true
		o := newAreas(func(ctx context.Context) (map[area]*blob.Store, error) {
			checks++
			if silent {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return map[area]*blob.Store{}, nil
		})
		begun := time.Now()
		_, err := o.now(t.Context())
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, checkFor, time.Since(begun))

		begun = time.Now()
		done := make(chan error)
		go func() {
			_, err := o.now(context.Background())
			done <- err
		}()
		synctest.Wait()
		silent = false
		o.forget()
		require.NoError(t, <-done, "it was checked again with the settings of now")
		require.Zero(t, time.Since(begun))
		require.Equal(t, 3, checks)
	})
}

// Each check of a store that writes over objects uses a new name, so it is asked once for each setting.
func TestAreas_AStoreThatOverwritesIsAskedOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		over := &rules{overwrites: true, left: errors.New("no removal")}
		o := newAreas(func(ctx context.Context) (map[area]*blob.Store, error) {
			return map[area]*blob.Store{}, checkBucket(ctx, over, "a")
		})
		ctx, stop := context.WithCancel(t.Context())
		var running sync.WaitGroup
		running.Go(func() { o.stayOpen(ctx, func() <-chan time.Time { return time.After(checkEvery) }) })
		time.Sleep(10 * checkEvery)
		synctest.Wait()
		_, err := o.now(t.Context())
		require.ErrorIs(t, err, errOverwrites)
		require.Len(t, over.objects, 2)
		over.overwrites, over.left = false, nil
		o.forget()
		_, err = o.now(t.Context())
		require.NoError(t, err)
		stop()
		running.Wait()
	})
}

func TestNotReady_SaysWhatIsWrong(t *testing.T) {
	var log bytes.Buffer
	logx.Setup(&log, ingest, false)
	t.Cleanup(func() { logx.Setup(os.Stdout, "", false) })
	code, status := "", 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = fmt.Fprintf(w, `<Error><Code>%s</Code><Message>north-bucket</Message></Error>`, code)
	}))
	defer server.Close()
	check := func() error {
		log.Reset()
		s, err := blob.Open(blob.Config{Endpoint: server.URL, Region: "north", Bucket: "north-bucket", AccessKey: "AKIANORTH", SecretKey: "b",
			Tenant: "tnt_01kdhs8c4e2v7m9qxw3tzr5b6n", Product: product})
		require.NoError(t, err)
		err = notReady(t.Context(), working, "no_answer", checkBucket(t.Context(), s, "a"))
		require.ErrorContains(t, err, "working area")
		for _, name := range []string{"north-bucket", "AKIANORTH", server.URL} {
			require.NotContains(t, log.String()+err.Error(), name)
		}
		return err
	}
	for _, c := range []struct {
		status     int
		code, kind string
	}{
		{404, "NoSuchBucket", "NoSuchBucket"}, {403, "AccessDenied", "AccessDenied"}, {403, "XAmzContentSHA256Mismatch", "XAmzContentSHA256Mismatch"},
		{403, "north-bucket", "unknown"}, {403, "AKIANORTH", "unknown"},
	} {
		code, status = c.code, c.status
		require.False(t, broken(check()))
		require.Contains(t, log.String(), "object_store.not_ready")
		require.Contains(t, log.String(), `"code":"working"`)
		require.Contains(t, log.String(), fmt.Sprintf(`"error_kind":%q`, c.kind))
		require.Contains(t, log.String(), fmt.Sprintf(`"status":%d`, c.status))
	}

	log.Reset()
	require.Error(t, notReady(t.Context(), sealed, "settings", errors.New("the settings are wrong")))
	require.Contains(t, log.String(), `"error_kind":"settings"`)
	log.Reset()
	require.ErrorIs(t, notReady(t.Context(), sealed, "no_answer", context.Canceled), context.Canceled)
	require.Empty(t, log.String(), "a caller that went away is no fault of the store")
}

func TestAreas_TheStartWaitsForBoth(t *testing.T) {
	away := errors.New("no answer")
	answers := []error{away, away, nil}
	o := newAreas(func(context.Context) (map[area]*blob.Store, error) {
		err := answers[0]
		answers = answers[1:]
		return map[area]*blob.Store{}, err
	})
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
	both := newAreas(func(context.Context) (map[area]*blob.Store, error) {
		asked <- struct{}{}
		return map[area]*blob.Store{sealed: <-answer}, nil
	})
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
	both := newAreas(func(ctx context.Context) (map[area]*blob.Store, error) {
		return map[area]*blob.Store{sealed: {}, working: {}}, checkBucket(ctx, &rules{kept: kept}, "a")
	})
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
