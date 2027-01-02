package note

import (
	"bytes"
	"context"
	"encoding/base64"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/sealer"
	"github.com/iRavenIO/odin/pkg/testkit"
)

// shelf keeps objects, and seals by writing the place before the text.
type shelf struct {
	objects map[string][]byte
	away    bool
}

func (s *shelf) PutIfAbsent(_ context.Context, key string, r io.Reader, _ int64) (bool, error) {
	b, err := io.ReadAll(r)
	s.objects[key] = b
	return true, err
}
func (s *shelf) Delete(_ context.Context, key string) error { delete(s.objects, key); return nil }
func (s *shelf) Get(_ context.Context, key string) (io.ReadCloser, error) {
	b, ok := s.objects[key]
	if !ok {
		return nil, errs.New("not_found")
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}
func (s *shelf) Seal(_ context.Context, key string, plain []byte, aad string) (string, error) {
	return key + " " + aad + " " + base64.StdEncoding.EncodeToString(plain), nil
}
func (s *shelf) Open(_ context.Context, key, sealed, aad string) ([]byte, error) {
	if s.away {
		return nil, errs.New("key_service_unavailable")
	}
	plain, ok := strings.CutPrefix(sealed, key+" "+aad+" ")
	if !ok {
		return nil, sealer.ErrOpen
	}
	return base64.StdEncoding.DecodeString(plain)
}

func TestRead(t *testing.T) {
	s := &shelf{objects: map[string][]byte{}}
	n := &Notes{Objects: s, Sealer: s, Clock: testkit.Clock(time.UnixMicro(7)), Tenant: "tnt_one"}
	r := &Reader{Objects: s, Opener: s, Tenant: "tnt_one"}
	ctx := t.Context()
	is, err := n.Put(ctx, "vp_one", "She left.")
	require.NoError(t, err)
	got, err := r.Read(ctx, is.ID)
	require.NoError(t, err)
	require.Equal(t, Read{Note: is, Author: "vp_one", Text: "She left.", At: time.UnixMicro(7).UTC()}, got)

	good := s.objects[Key(is.ID)]
	seal := func(plain string) []byte {
		sealed, _ := s.Seal(ctx, sealKey, []byte(plain), n.place(is.ID))
		return []byte(sealed)
	}
	for name, bad := range map[string][]byte{
		"not sealed": []byte("text"), "no JSON": seal("text"), "no salt": seal(`{"at":7,"author":"vp_one","id":"` + is.ID + `","text":"She left."}`),
		"another id": []byte(strings.ReplaceAll(string(good), is.ID, "vnt_two")), "too large": bytes.Repeat([]byte("a"), maxObject+1),
	} {
		s.objects[Key(is.ID)] = bad
		_, err = r.Read(ctx, is.ID)
		require.ErrorIs(t, err, ErrDiffers, name)
	}
	s.objects[Key(is.ID)] = good
	s.away = true
	_, err = r.Read(ctx, is.ID)
	require.True(t, errs.Is(err, "key_service_unavailable"))
	s.away = false
	_, err = r.Read(ctx, "vnt_none")
	require.ErrorIs(t, err, ErrGone)
	_, err = (&Reader{Objects: s, Opener: s, Tenant: "tnt_two"}).Read(ctx, is.ID)
	require.ErrorIs(t, err, ErrDiffers, "another ledger")
}

func TestIDOf(t *testing.T) {
	for object, id := range map[string]string{"note/vnt_a.note": "vnt_a", "note/vnt_a": "", "wait/vnt_a.note": "", "note/": ""} {
		require.Equal(t, id, IDOf(object), object)
	}
}
