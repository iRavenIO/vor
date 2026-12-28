//go:build integration

package app

import (
	"context"
	"net/url"
	"os/exec"
	"strings"
	"testing"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/ids"
)

func TestIngest_DoesNotStartOnABucketWithVersions(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	u, err := url.Parse(s.stack.Var("DEV_OBJECT_STORE_ENDPOINT"))
	require.NoError(t, err)
	c, err := minio.New(u.Host, &minio.Options{Secure: u.Scheme == "https", Region: s.stack.Var("DEV_OBJECT_STORE_REGION"),
		Creds:        credentials.NewStaticV4(s.stack.Var("DEV_OBJECT_STORE_ACCESS_KEY"), s.stack.Var("DEV_OBJECT_STORE_SECRET_KEY"), ""),
		BucketLookup: minio.BucketLookupPath})
	require.NoError(t, err)
	bucket := "vor-test-" + strings.ToLower(strings.TrimPrefix(ids.New("tst"), "tst_"))
	require.NoError(t, c.MakeBucket(t.Context(), bucket, minio.MakeBucketOptions{Region: s.stack.Var("DEV_OBJECT_STORE_REGION")}))
	t.Cleanup(func() { require.NoError(t, c.RemoveBucket(context.Background(), bucket)) })
	require.NoError(t, c.EnableVersioning(t.Context(), bucket))
	values := s.values(t)
	values[objectStore+"bucket"] = map[string]any{"value": bucket, "version": 2}
	keepEntry(t, s.stack.Cache(), cache.Key("odin", "settings", "vor"), map[string]any{"v": 1, "values": values})

	cmd := exec.CommandContext(t.Context(), s.program, ingest)
	cmd.Env = append(s.env, "ODIN_HTTP_ADDR="+freeAddress(t), "ODIN_INTERNAL_ADDR="+freeAddress(t))
	out, err := cmd.CombinedOutput()
	require.Error(t, err, "it ended by itself, with a fault")
	require.Contains(t, string(out), bucket)
	require.Contains(t, string(out), "keeps old versions")
	for o := range c.ListObjects(t.Context(), bucket, minio.ListObjectsOptions{Recursive: true, WithVersions: true}) {
		require.NoError(t, o.Err)
		t.Fatal("something was written")
	}
}
