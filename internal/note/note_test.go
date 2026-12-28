package note

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/testkit"
)

type kept struct {
	name, key, place string
	plain, stored    []byte
}

func (k *kept) Seal(_ context.Context, key string, plain []byte, aad string) (string, error) {
	k.key, k.place, k.plain = key, aad, bytes.Clone(plain)
	return "sealed", nil
}

func (k *kept) PutIfAbsent(_ context.Context, name string, r io.Reader, _ int64) (bool, error) {
	var err error
	k.name = name
	k.stored, err = io.ReadAll(r)
	return true, err
}

func (k *kept) Delete(_ context.Context, name string) error {
	if name == k.name {
		k.name = ""
	}
	return nil
}

func TestPut(t *testing.T) {
	k := &kept{}
	n := &Notes{Objects: k, Sealer: k, Clock: testkit.Clock(time.UnixMicro(7)), Tenant: "tnt_one"}
	is, err := n.Put(t.Context(), "vp_01kdhs8c4e2v7m9qxw3tzr5b6n", "She left.")
	require.NoError(t, err)
	require.Equal(t, "note/"+is.ID+".note", k.name)
	require.Equal(t, "odin-vor-notes", k.key)
	require.Equal(t, "vor_note/tnt_one/vor/note/"+is.ID+".note", k.place)
	require.Equal(t, "sealed", string(k.stored))
	v, err := record.Parse(k.plain, record.MaxRecord)
	require.NoError(t, err)
	salt, _ := v.Get("salt").Text()
	require.Len(t, salt, 44)
	want := `{"at":7,"author":"vp_01kdhs8c4e2v7m9qxw3tzr5b6n","id":"` + is.ID + `","salt":"` + salt + `","text":"She left."}`
	require.Equal(t, want, string(k.plain))
	require.Equal(t, record.HashOf([]byte(`{"salt":"`+salt+`","text":"She left."}`)).String(), is.Said)
	require.NoError(t, n.Drop(t.Context(), is))
	require.Empty(t, k.name)
}

func TestCheck(t *testing.T) {
	for text, good := range map[string]bool{"a": true, strings.Repeat("å", MaxText): true, strings.Repeat("a", MaxText+1): false, "": false, " \n": false, "\xff": false} {
		require.Equal(t, good, Check(text) == nil, "%.10q", text)
	}
}
