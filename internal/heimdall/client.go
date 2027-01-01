// Package heimdall asks Heimdall for the name of a person or of a key, with a service key of Vör's own. It reads nothing
// else, and no name and no key comes into an error of it.
package heimdall

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"time"
)

var (
	// ErrNotFound says that Heimdall has no such person or key.
	ErrNotFound = errors.New("heimdall: there is no such person or key")
	// ErrNoKey says that no service key is set.
	ErrNoKey = errors.New("heimdall: no service key is set")
	// ErrUnavailable says that Heimdall did not give an answer that can be used.
	ErrUnavailable = errors.New("heimdall: no answer")
)

const (
	// askFor is how long one request may take, and mostBytes how long an answer may be.
	askFor    = 5 * time.Second
	mostBytes = 64 << 10
)

// Client asks one installation of Heimdall.
type Client struct {
	// Base is the address of the installation, without a path.
	Base string
	// Key gives the service key, or ErrNoKey. The caller's copy is wiped after each request.
	Key func(ctx context.Context) ([]byte, error)
	// HTTP is the client to use, or nil for one that follows no redirect.
	HTTP *http.Client
}

var direct = &http.Client{Timeout: askFor, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

// UserName gives the name of a user as it is shown.
func (c *Client) UserName(ctx context.Context, id string) (string, error) {
	var answer struct {
		Name string `json:"display_name"`
	}
	err := c.get(ctx, "/heimdall/v1/users/"+url.PathEscape(id), &answer)
	return answer.Name, err
}

// KeyName gives the name of a key.
func (c *Client) KeyName(ctx context.Context, id string) (string, error) {
	var answer struct {
		Name string `json:"name"`
	}
	err := c.get(ctx, "/heimdall/v1/keys/"+url.PathEscape(id)+"/name", &answer)
	return answer.Name, err
}

func (c *Client) get(ctx context.Context, path string, into any) error {
	key, err := c.Key(ctx)
	if err != nil {
		return err
	}
	defer clear(key)
	if len(key) == 0 {
		return ErrNoKey
	}
	ctx, cancel := context.WithTimeout(ctx, askFor)
	defer cancel()
	r, err := http.NewRequestWithContext(ctx, http.MethodGet, c.Base+path, nil)
	if err != nil {
		return ErrUnavailable
	}
	r.Header.Set("Authorization", "Bearer "+string(key))
	r.Header.Set("Accept", "application/json")
	client := c.HTTP
	if client == nil {
		client = direct
	}
	answer, err := client.Do(r)
	if err != nil {
		return ErrUnavailable // the error of the client can name the address, and is not passed on
	}
	defer func() { _ = answer.Body.Close() }()
	switch {
	case answer.StatusCode == http.StatusNotFound:
		return ErrNotFound
	case answer.StatusCode != http.StatusOK:
		return ErrUnavailable
	}
	body, err := io.ReadAll(io.LimitReader(answer.Body, mostBytes+1))
	if err != nil || len(body) > mostBytes || json.Unmarshal(body, into) != nil {
		return ErrUnavailable
	}
	return nil
}
