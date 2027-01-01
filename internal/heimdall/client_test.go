package heimdall

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestClient(t *testing.T) {
	var asked []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked = append(asked, r.Method+" "+r.URL.EscapedPath()+" "+r.Header.Get("Authorization"))
		switch r.URL.Path {
		case "/heimdall/v1/users/usr_1":
			_, _ = w.Write([]byte(`{"id":"usr_1","display_name":"Anna Example","email":"anna@example.com","role":"admin"}`))
		case "/heimdall/v1/keys/key_1/name":
			_, _ = w.Write([]byte(`{"id":"key_1","name":"The deploy key"}`))
		case "/heimdall/v1/users/usr_gone":
			w.WriteHeader(http.StatusNotFound)
		case "/heimdall/v1/users/usr_moved":
			http.Redirect(w, r, "/heimdall/v1/users/usr_1", http.StatusFound)
		case "/heimdall/v1/users/usr_long":
			_, _ = w.Write([]byte(`{"display_name":"` + strings.Repeat("a", mostBytes) + `"}`))
		case "/heimdall/v1/users/usr_odd":
			_, _ = w.Write([]byte(`not json`))
		default:
			w.WriteHeader(http.StatusForbidden)
		}
	}))
	defer server.Close()
	secret := "a-service-key"
	c := &Client{Base: server.URL, Key: func(context.Context) ([]byte, error) { return []byte(secret), nil }}
	ctx := t.Context()

	name, err := c.UserName(ctx, "usr_1")
	require.NoError(t, err)
	require.Equal(t, "Anna Example", name)
	name, err = c.KeyName(ctx, "key_1")
	require.NoError(t, err)
	require.Equal(t, "The deploy key", name)
	require.Equal(t, []string{"GET /heimdall/v1/users/usr_1 Bearer a-service-key", "GET /heimdall/v1/keys/key_1/name Bearer a-service-key"}, asked)

	_, err = c.UserName(ctx, "usr_gone")
	require.ErrorIs(t, err, ErrNotFound)
	// An id is one part of the path, whatever it holds.
	asked = nil
	_, err = c.UserName(ctx, "../keys/key_1/name?x=")
	require.ErrorIs(t, err, ErrUnavailable)
	require.Equal(t, []string{"GET /heimdall/v1/users/..%2Fkeys%2Fkey_1%2Fname%3Fx= Bearer a-service-key"}, asked)
	for _, id := range []string{"usr_moved", "usr_long", "usr_odd", "usr_other"} {
		_, err = c.UserName(ctx, id)
		require.ErrorIs(t, err, ErrUnavailable, id)
		require.NotContains(t, err.Error(), secret)
		require.NotContains(t, err.Error(), server.URL)
	}

	// Without a key nothing is asked.
	asked = nil
	none := &Client{Base: server.URL, Key: func(context.Context) ([]byte, error) { return nil, ErrNoKey }}
	_, err = none.UserName(ctx, "usr_1")
	require.ErrorIs(t, err, ErrNoKey)
	empty := &Client{Base: server.URL, Key: func(context.Context) ([]byte, error) { return []byte{}, nil }}
	_, err = empty.KeyName(ctx, "key_1")
	require.ErrorIs(t, err, ErrNoKey)
	require.Empty(t, asked)

	// Nobody answers.
	server.Close()
	_, err = c.UserName(ctx, "usr_1")
	require.ErrorIs(t, err, ErrUnavailable)
	require.NotContains(t, err.Error(), "127.0.0.1")
}
