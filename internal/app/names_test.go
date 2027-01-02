package app

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/vor/internal/heimdall"
	"github.com/iRavenIO/vor/internal/persons"
)

// What Heimdall answers, as the persons hear it: a name, nobody to name, or nobody who answers now.
func TestNamed(t *testing.T) {
	var asked []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked = append(asked, r.URL.Path)
		switch r.URL.Path {
		case "/heimdall/v1/users/usr_1":
			_, _ = w.Write([]byte(`{"display_name":"Anna Example"}`))
		case "/heimdall/v1/keys/key_1/name":
			_, _ = w.Write([]byte(`{"id":"key_1","name":"The deploy key"}`))
		case "/heimdall/v1/users/usr_gone":
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusForbidden)
		}
	}))
	defer server.Close()
	key := func(context.Context) ([]byte, error) { return []byte("a-key-of-the-test"), nil }
	n := named{&heimdall.Client{Base: server.URL, Key: key}}
	ctx := t.Context()

	name, err := n.Name(ctx, persons.Person{ID: "usr_1", Kind: persons.KindPerson})
	require.NoError(t, err)
	require.Equal(t, "Anna Example", name)
	name, err = n.Name(ctx, persons.Person{ID: "key_1", Kind: persons.KindKey})
	require.NoError(t, err)
	require.Equal(t, "The deploy key", name)
	require.Equal(t, []string{"/heimdall/v1/users/usr_1", "/heimdall/v1/keys/key_1/name"}, asked)

	// Nobody to name is not asked for again soon. Anything else may come later.
	_, err = n.Name(ctx, persons.Person{ID: "usr_gone", Kind: persons.KindPerson})
	require.ErrorIs(t, err, persons.ErrNoName)
	_, err = n.Name(ctx, persons.Person{ID: "usr_other", Kind: persons.KindPerson})
	require.Error(t, err)
	require.NotErrorIs(t, err, persons.ErrNoName)

	// Without a service key nobody is asked, and the name may come later.
	asked = nil
	none := named{&heimdall.Client{Base: server.URL, Key: func(context.Context) ([]byte, error) { return nil, heimdall.ErrNoKey }}}
	_, err = none.Name(ctx, persons.Person{ID: "usr_1", Kind: persons.KindPerson})
	require.ErrorIs(t, err, heimdall.ErrNoKey)
	require.NotErrorIs(t, err, persons.ErrNoName)
	require.Empty(t, asked)
}
