package stamp

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha512"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"strings"
	"time"
)

var (
	// ErrAddress says that the address of the authority is not one that is asked.
	ErrAddress = errors.New("stamp: the address of the authority must be https")
	// ErrAway says that the authority gave no answer that can be used. It names no address.
	ErrAway = errors.New("stamp: the authority gave no answer")
)

// askFor is how long one request may take.
const askFor = 10 * time.Second

// Address tells whether an address is one that Vör asks: https, with a host, without a name or a password in it.
func Address(address string) bool {
	u, err := url.Parse(address)
	return err == nil && u.Scheme == "https" && u.Host != "" && u.User == nil && u.Fragment == ""
}

// Certificates reads the certificates of a PEM text. A block that is no certificate is a fault, and so is none at all.
func Certificates(text string) ([]*x509.Certificate, error) {
	var out []*x509.Certificate
	rest := []byte(text)
	for {
		var block *pem.Block
		if block, rest = pem.Decode(rest); block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			return nil, form("a block that is no certificate")
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, form("a certificate does not read")
		}
		out = append(out, cert)
	}
	if len(out) == 0 || strings.TrimSpace(string(rest)) != "" {
		return nil, form("no certificates")
	}
	return out, nil
}

// pinPrefix begins the hash of a certificate.
const pinPrefix = "sha384:"

// Trusted reads what the owner gave: each item is a certificate as PEM, or "sha384:" and the SHA-384 hash of a certificate
// that the authority sends along with its tokens. A setting holds 2,000 characters, and not every certificate fits.
func Trusted(items []string) (chain []*x509.Certificate, pins [][]byte, err error) {
	for _, item := range items {
		if hash, ok := strings.CutPrefix(strings.TrimSpace(item), pinPrefix); ok {
			pin, err := hex.DecodeString(hash)
			if err != nil || len(pin) != sha512.Size384 {
				return nil, nil, form("no hash of a certificate")
			}
			pins = append(pins, pin)
			continue
		}
		certs, err := Certificates(item)
		if err != nil {
			return nil, nil, err
		}
		chain = append(chain, certs...)
	}
	if len(chain) == 0 && len(pins) == 0 {
		return nil, nil, form("no certificates")
	}
	return chain, pins, nil
}

// Ask asks the authority at address for a token over a SHA-384 hash. Only the hash and a random number leave. It gives the
// token as it came and the number, and checks nothing of the token. transport is nil but in a test.
func Ask(ctx context.Context, transport http.RoundTripper, address string, hash []byte) ([]byte, *big.Int, error) {
	if !Address(address) {
		return nil, nil, ErrAddress
	}
	random := make([]byte, 16)
	if _, err := rand.Read(random); err != nil {
		return nil, nil, ErrAway
	}
	nonce := new(big.Int).SetBytes(random)
	nonce.Add(nonce, big.NewInt(1))
	body, err := Request(hash, nonce)
	if err != nil {
		return nil, nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, askFor)
	defer cancel()
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, address, bytes.NewReader(body))
	if err != nil {
		return nil, nil, ErrAddress
	}
	r.Header.Set("Content-Type", "application/timestamp-query")
	r.Header.Set("Accept", "application/timestamp-reply")
	client := &http.Client{Transport: transport, Timeout: askFor,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	answer, err := client.Do(r)
	if err != nil {
		return nil, nil, ErrAway // the error of the client names the address
	}
	defer func() { _ = answer.Body.Close() }()
	if answer.StatusCode != http.StatusOK {
		return nil, nil, ErrAway
	}
	got, err := io.ReadAll(io.LimitReader(answer.Body, MaxBytes+1))
	if err != nil || len(got) > MaxBytes {
		return nil, nil, ErrAway
	}
	token, err := Granted(got)
	if err != nil {
		return nil, nil, err
	}
	return token, nonce, nil
}
