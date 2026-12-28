//go:build integration

package app

import (
	"context"
	"net/url"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/persons"
	"github.com/iRavenIO/vor/internal/segment"
)

// buckets speaks to the object store of the development stack without the limits of the blob package.
func (s *setup) buckets(t *testing.T) *minio.Client {
	t.Helper()
	u, err := url.Parse(s.stack.Var("DEV_OBJECT_STORE_ENDPOINT"))
	require.NoError(t, err)
	c, err := minio.New(u.Host, &minio.Options{Secure: u.Scheme == "https", Region: s.stack.Var("DEV_OBJECT_STORE_REGION"),
		Creds:        credentials.NewStaticV4(s.stack.Var("DEV_OBJECT_STORE_ACCESS_KEY"), s.stack.Var("DEV_OBJECT_STORE_SECRET_KEY"), ""),
		BucketLookup: minio.BucketLookupPath})
	require.NoError(t, err)
	return c
}

// newBucket makes a bucket that is removed at the end, with what is in it.
func (s *setup) newBucket(t *testing.T, c *minio.Client) string {
	t.Helper()
	name := "vor-test-" + strings.ToLower(strings.TrimPrefix(ids.New("tst"), "tst_"))
	require.NoError(t, c.MakeBucket(t.Context(), name, minio.MakeBucketOptions{Region: s.stack.Var("DEV_OBJECT_STORE_REGION")}))
	t.Cleanup(func() {
		for _, o := range everything(t, c, name) {
			require.NoError(t, c.RemoveObject(context.Background(), name, o, minio.RemoveObjectOptions{}))
		}
		require.NoError(t, c.RemoveBucket(context.Background(), name))
	})
	return name
}

func everything(t *testing.T, c *minio.Client, bucket string) (keys []string) {
	t.Helper()
	for o := range c.ListObjects(context.Background(), bucket, minio.ListObjectsOptions{Recursive: true}) {
		require.NoError(t, o.Err)
		keys = append(keys, o.Key)
	}
	return keys
}

// useBuckets sets the bucket of the installation and that of the sealed area.
func (s *setup) useBuckets(t *testing.T, installation, sealedOne string) {
	t.Helper()
	values := s.values(t)
	values[objectStore+"bucket"] = map[string]any{"value": installation, "version": 2}
	values[sealedBucket] = map[string]any{"value": sealedOne, "version": 2}
	keepEntry(t, s.stack.Cache(), cache.Key("odin", "settings", "vor"), map[string]any{"v": 1, "values": values})
}

func TestIngest_DoesNotStartOnABucketWithVersions(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	c := s.buckets(t)
	plain, kept, suspended := s.newBucket(t, c), s.newBucket(t, c), s.newBucket(t, c)
	require.NoError(t, c.EnableVersioning(t.Context(), kept))
	require.NoError(t, c.EnableVersioning(t.Context(), suspended))
	require.NoError(t, c.SuspendVersioning(t.Context(), suspended))
	for name, b := range map[string]struct {
		installation, sealed, says string
	}{
		"one bucket":            {kept, "", `sealed area, bucket "` + kept},
		"the sealed one":        {plain, kept, `sealed area, bucket "` + kept},
		"the working one":       {kept, plain, `working area, bucket "` + kept},
		"it was on once":        {plain, suspended, `sealed area, bucket "` + suspended},
		"it was on once, below": {suspended, plain, `working area, bucket "` + suspended},
	} {
		t.Run(name, func(t *testing.T) {
			s.useBuckets(t, b.installation, b.sealed)
			cmd := exec.CommandContext(t.Context(), s.program, ingest)
			cmd.Env = append(slices.Clone(s.env), "ODIN_HTTP_ADDR="+freeAddress(t), "ODIN_INTERNAL_ADDR="+freeAddress(t))
			out, err := cmd.CombinedOutput()
			require.Error(t, err, "it ended by itself, with a fault")
			require.Contains(t, strings.ReplaceAll(string(out), `\"`, `"`), b.says)
			require.Contains(t, string(out), "keeps old versions")
			for _, bucket := range []string{plain, kept, suspended} {
				for o := range c.ListObjects(t.Context(), bucket, minio.ListObjectsOptions{Recursive: true, WithVersions: true}) {
					require.NoError(t, o.Err)
					t.Fatal("something was written")
				}
			}
		})
	}
}

func TestIngest_TwoBuckets(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	c := s.buckets(t)
	north, south := s.newBucket(t, c), s.newBucket(t, c)
	s.useBuckets(t, north, south)

	b, err := readBoot(func(name string) string {
		for _, v := range slices.Backward(s.env) {
			if value, ok := strings.CutPrefix(v, name+"="); ok {
				return value
			}
		}
		return ""
	})
	require.NoError(t, err)
	p := &program{boot: b, service: ingest}
	t.Cleanup(p.close)
	require.NoError(t, p.open())
	ctx, stop := context.WithCancel(context.Background())
	var running sync.WaitGroup
	t.Cleanup(func() { stop(); running.Wait() })
	require.NoError(t, p.settings.Start(ctx, p.cache, p.queue))
	require.True(t, p.canSign(ctx))
	both := p.areas()
	_, err = both.now(ctx)
	require.NoError(t, err)
	require.Empty(t, everything(t, c, north), "a look leaves nothing behind")
	require.Empty(t, everything(t, c, south))

	l, err := p.newLedger(both.of(sealed), p.newRegistry(both.of(sealed)))
	require.NoError(t, err)
	running.Go(func() { l.Run(ctx) })
	_, err = p.newPersons(both, l).Append(ctx, []persons.Person{anna}, func([]string) ([]record.Value, error) { return nil, nil })
	require.NoError(t, err)
	segments := segment.New(segment.Options{Sealed: both.of(sealed), Working: both.of(working), Sealer: p.sealer, Clock: clock.System{}, Tenant: p.tenant})
	stream := segment.Stream{Owner: "vp_01kdhs8c4e2v7m9qxw3tzr5b6n", Device: "0b7e1c52-7d0b-4c39-9a51-2f6f1f0a7c11", ID: segment.Installation}
	for _, where := range []segment.Area{segment.Held, segment.Waiting} {
		_, err := segments.Write(ctx, where, stream, clock.System{}.Now(), segment.Content{RecordSchema: "aviary-record/v1", First: 1, Last: 1,
			Records: [][]byte{[]byte("{}")}})
		require.NoError(t, err)
	}
	folders := func(bucket string) (out []string) {
		for _, key := range everything(t, c, bucket) {
			folder, _, _ := strings.Cut(strings.TrimPrefix(key, p.tenant+"/vor/"), "/")
			out = append(out, folder)
		}
		slices.Sort(out)
		return slices.Compact(out)
	}
	require.Equal(t, []string{"key", "ledger", "seg"}, folders(south))
	require.Equal(t, []string{"wait", "who"}, folders(north))
}
