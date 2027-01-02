package stamp_test

import (
	"crypto/sha512"
	"crypto/x509"
	"encoding/asn1"
	"encoding/hex"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/vor/internal/stamp"
	"github.com/iRavenIO/vor/internal/stamp/stamptest"
)

var start = time.Date(2027, 1, 2, 10, 0, 0, 0, time.UTC)

func at() time.Time { return start }

func hashOf(text string) []byte {
	s := sha512.Sum384([]byte(text))
	return s[:]
}

func read(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile("testdata/" + name)
	require.NoError(t, err)
	return data
}

// A token that OpenSSL made: the reader is held against another implementation, down to the signature.
func TestVerify_ATokenOfOpenSSL(t *testing.T) {
	token, err := stamp.Granted(read(t, "openssl-reply.tsr"))
	require.NoError(t, err)
	is, err := stamp.Parse(token)
	require.NoError(t, err)
	hash := read(t, "openssl-hash.bin")
	require.Equal(t, hash, is.Imprint)
	require.Equal(t, time.Date(2027, 1, 2, 0, 23, 5, 0, time.UTC), is.Time)
	nonce, _ := new(big.Int).SetString("92AD53159D42246D", 16)
	require.Equal(t, nonce, is.Nonce)

	root, err := stamp.Certificates(string(read(t, "openssl-root.pem")))
	require.NoError(t, err)
	signer, err := stamp.Certificates(string(read(t, "openssl-signer.pem")))
	require.NoError(t, err)
	check := stamp.Check{Imprint: hash, Nonce: nonce, Chain: root, Now: is.Time.Add(time.Minute), Within: 5 * time.Minute}
	cert, err := is.Verify(check)
	require.NoError(t, err)
	require.Equal(t, signer[0].Raw, cert.Raw)
	// The signing certificate alone is a chain too: the owner trusts what the owner gives.
	check.Chain = signer
	_, err = is.Verify(check)
	require.NoError(t, err)

	// With one bit changed it is no token, or a check fails, or the bit lies in a part that nothing signs (the
	// certificates that came along, the list of digests) and the token says what it said.
	check.Chain = root
	held := 0
	for i := range token {
		for bit := range 8 {
			changed := append([]byte{}, token...)
			changed[i] ^= 1 << bit
			other, err := stamp.Parse(changed)
			if err != nil {
				continue
			}
			by, err := other.Verify(check)
			if err != nil {
				continue
			}
			held++
			require.Equal(t, signer[0].Raw, by.Raw, "byte %d", i)
			require.Equal(t, is.Imprint, other.Imprint, "byte %d", i)
			require.Equal(t, is.Time, other.Time, "byte %d", i)
			require.Equal(t, is.Serial, other.Serial, "byte %d", i)
		}
	}
	// The root that OpenSSL sent along is most of what nothing signs: the chain of the owner counts, not that copy.
	require.Less(t, held, len(token)*8/2)
	require.Positive(t, held)
}

func TestVerify_EachKindOfKey(t *testing.T) {
	for _, kind := range []string{stamptest.ECDSA, stamptest.RSA, stamptest.Ed25519} {
		a := stamptest.New(t, kind, at)
		hash, nonce := hashOf("a block"), big.NewInt(77)
		is, err := stamp.Parse(a.Token(t, hash, nonce))
		require.NoError(t, err, kind)
		cert, err := is.Verify(stamp.Check{Imprint: hash, Nonce: nonce, Chain: []*x509.Certificate{a.Root}, Now: start, Within: 5 * time.Minute})
		require.NoError(t, err, kind)
		require.Equal(t, a.Cert.Raw, cert.Raw)
		require.Equal(t, start, is.Time)
	}
}

func TestVerify_WhatIsRefused(t *testing.T) {
	a, other := stamptest.New(t, stamptest.ECDSA, at), stamptest.New(t, stamptest.ECDSA, at)
	hash, nonce := hashOf("a block"), big.NewInt(77)
	good := stamp.Check{Imprint: hash, Nonce: nonce, Chain: []*x509.Certificate{a.Root}, Now: start, Within: 5 * time.Minute}
	refused := func(from *stamptest.Authority, change func(*stamptest.Answer), check stamp.Check, want error) {
		t.Helper()
		from.Change = change
		defer func() { from.Change = nil }()
		is, err := stamp.Parse(from.Token(t, hash, nonce))
		require.NoError(t, err)
		_, err = is.Verify(check)
		require.ErrorIs(t, err, want)
	}
	// Over another imprint.
	refused(a, func(is *stamptest.Answer) { is.Imprint = hashOf("another block") }, good, stamp.ErrImprint)
	// The answer to another request, or to none.
	refused(a, func(is *stamptest.Answer) { is.Nonce = big.NewInt(78) }, good, stamp.ErrNonce)
	refused(a, func(is *stamptest.Answer) { is.Nonce = nil }, good, stamp.ErrNonce)
	// Signed by another authority, with its certificate in the token, or with ours named and theirs signing.
	refused(other, nil, good, stamp.ErrSigner)
	refused(a, func(is *stamptest.Answer) { is.Signer = other }, good, stamp.ErrSigner)
	// The certificate is not in the token and not in the chain.
	refused(a, func(is *stamptest.Answer) { is.NoCertificate = true }, good, stamp.ErrSigner)
	// A signature that does not hold.
	refused(a, func(is *stamptest.Answer) { is.Damage = true }, good, stamp.ErrSignature)
	// Ten minutes off, either way. Five minutes are taken.
	for _, off := range []time.Duration{10 * time.Minute, -10 * time.Minute, 5*time.Minute + time.Second} {
		refused(a, func(is *stamptest.Answer) { is.Time = start.Add(off) }, good, stamp.ErrTime)
	}
	for _, off := range []time.Duration{5 * time.Minute, -5 * time.Minute} {
		a.Change = func(is *stamptest.Answer) { is.Time = start.Add(off) }
		is, err := stamp.Parse(a.Token(t, hash, nonce))
		require.NoError(t, err)
		_, err = is.Verify(good)
		require.NoError(t, err)
	}
	a.Change = nil

	// A certificate that may not stamp: another use, a second use beside it, or a use that need not be understood.
	for _, u := range []stamptest.Usage{{Other: true}, {Both: true}, {Soft: true}} {
		not := stamptest.NewWith(t, stamptest.ECDSA, at, u)
		check := good
		check.Chain = []*x509.Certificate{not.Root}
		refused(not, nil, check, stamp.ErrUsage)
		// Not even when the owner gives that very certificate.
		check.Chain = []*x509.Certificate{not.Cert}
		refused(not, nil, check, stamp.ErrUsage)
	}
	// A certificate that was not good at the time of the token.
	ended := stamptest.NewWith(t, stamptest.ECDSA, at, stamptest.Usage{From: start.AddDate(-2, 0, 0), Until: start.Add(-time.Hour)})
	check := good
	check.Chain = []*x509.Certificate{ended.Root}
	refused(ended, nil, check, stamp.ErrSigner)

	// The hash of a certificate that comes with the token counts as that certificate does. The hash of another one, or of
	// one that did not come along, counts for nothing.
	a.Change = nil
	is, err := stamp.Parse(a.Token(t, hash, nonce))
	require.NoError(t, err)
	pin := sha512.Sum384(a.Cert.Raw)
	rootPin := sha512.Sum384(a.Root.Raw)
	elsewhere := sha512.Sum384(other.Cert.Raw)
	check = good
	check.Chain, check.Pins = nil, [][]byte{pin[:]}
	_, err = is.Verify(check)
	require.NoError(t, err)
	for _, pins := range [][][]byte{nil, {elsewhere[:]}, {rootPin[:]}, {pin[:47]}} {
		check.Pins = pins
		_, err = is.Verify(check)
		require.ErrorIs(t, err, stamp.ErrSigner)
	}
	chain, pins, err := stamp.Trusted([]string{stamptest.PEM(a.Root), "sha384:" + hex.EncodeToString(pin[:])})
	require.NoError(t, err)
	require.Len(t, chain, 1)
	require.Equal(t, [][]byte{pin[:]}, pins)
	for _, none := range [][]string{nil, {""}, {"sha384:"}, {"sha384:00"}, {"sha256:" + hex.EncodeToString(pin[:])}} {
		_, _, err = stamp.Trusted(none)
		require.ErrorIs(t, err, stamp.ErrForm)
	}

	// With the signing certificate in the chain, the token needs none.
	a.Change = func(is *stamptest.Answer) { is.NoCertificate = true }
	is, err = stamp.Parse(a.Token(t, hash, nonce))
	require.NoError(t, err)
	check = good
	check.Chain = []*x509.Certificate{a.Cert}
	_, err = is.Verify(check)
	require.NoError(t, err)
}

func TestParse_WhatIsNoToken(t *testing.T) {
	a := stamptest.New(t, stamptest.ECDSA, at)
	token := a.Token(t, hashOf("a block"), big.NewInt(1))
	for name, data := range map[string][]byte{
		"nothing":          nil,
		"a word":           []byte("token"),
		"cut":              token[:len(token)-1],
		"more at the end":  append(append([]byte{}, token...), 0),
		"too long":         make([]byte, stamp.MaxBytes+1),
		"only a sequence":  {0x30, 0x00},
		"an endless thing": {0x30, 0x80, 0x00, 0x00},
	} {
		_, err := stamp.Parse(data)
		require.ErrorIs(t, err, stamp.ErrForm, name)
	}
}

func TestGranted(t *testing.T) {
	type status struct{ Status int }
	type reply struct {
		Status status
		Token  asn1.RawValue `asn1:"optional"`
	}
	token := asn1.RawValue{FullBytes: []byte{0x30, 0x03, 0x02, 0x01, 0x05}}
	for n, granted := range map[int]bool{0: true, 1: true, 2: false, 3: false, 5: false} {
		der, err := asn1.Marshal(reply{Status: status{n}, Token: token})
		require.NoError(t, err)
		got, err := stamp.Granted(der)
		if granted {
			require.NoError(t, err)
			require.Equal(t, token.FullBytes, got)
			continue
		}
		require.ErrorIs(t, err, stamp.ErrForm, n)
	}
	// Granted, and no token.
	der, err := asn1.Marshal(reply{})
	require.NoError(t, err)
	_, err = stamp.Granted(der)
	require.ErrorIs(t, err, stamp.ErrForm)
	_, err = stamp.Granted(make([]byte, stamp.MaxBytes+1))
	require.ErrorIs(t, err, stamp.ErrForm)
}

func TestAsk(t *testing.T) {
	a := stamptest.New(t, stamptest.ECDSA, at)
	address, transport := a.Serve(t)
	hash := hashOf("a block")
	token, nonce, err := stamp.Ask(t.Context(), transport, address, hash)
	require.NoError(t, err)
	is, err := stamp.Parse(token)
	require.NoError(t, err)
	_, err = is.Verify(stamp.Check{Imprint: hash, Nonce: nonce, Chain: []*x509.Certificate{a.Root}, Now: start, Within: 5 * time.Minute})
	require.NoError(t, err)
	// Each request has a number of its own.
	_, second, err := stamp.Ask(t.Context(), transport, address, hash)
	require.NoError(t, err)
	require.NotEqual(t, nonce, second)
	require.Equal(t, 2, a.Asked)

	// Only https is asked, and nothing with a name or a password in the address.
	for _, bad := range []string{"", "http://time.example.org/", "ftp://time.example.org", "https://", "time.example.org",
		"https://name:word@time.example.org/", "https://time.example.org/#part"} {
		_, _, err = stamp.Ask(t.Context(), transport, bad, hash)
		require.ErrorIs(t, err, stamp.ErrAddress, bad)
	}
	require.Equal(t, 2, a.Asked)

	// An authority that is away, and an error that names no address.
	a.Away = true
	_, _, err = stamp.Ask(t.Context(), transport, address, hash)
	require.ErrorIs(t, err, stamp.ErrAway)
	require.NotContains(t, err.Error(), "127.0.0.1")

	// No redirect is followed, and a long answer is not read to its end.
	asked := 0
	odd := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked++
		if r.URL.Path == "/long" {
			_, _ = w.Write(make([]byte, stamp.MaxBytes+1))
			return
		}
		http.Redirect(w, r, "/long", http.StatusTemporaryRedirect)
	}))
	defer odd.Close()
	_, _, err = stamp.Ask(t.Context(), odd.Client().Transport, odd.URL, hash)
	require.ErrorIs(t, err, stamp.ErrAway)
	require.Equal(t, 1, asked)
	_, _, err = stamp.Ask(t.Context(), odd.Client().Transport, odd.URL+"/long", hash)
	require.ErrorIs(t, err, stamp.ErrAway)
}

func TestCertificates(t *testing.T) {
	a := stamptest.New(t, stamptest.ECDSA, at)
	got, err := stamp.Certificates(stamptest.PEM(a.Cert, a.Root))
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Equal(t, a.Cert.Raw, got[0].Raw)
	for name, text := range map[string]string{
		"nothing":       "",
		"a word":        "certificate",
		"a key":         "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n",
		"more behind":   stamptest.PEM(a.Cert) + "and more",
		"no real bytes": "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
	} {
		_, err := stamp.Certificates(text)
		require.ErrorIs(t, err, stamp.ErrForm, name)
	}
	require.True(t, strings.HasPrefix(stamptest.PEM(a.Cert), "-----BEGIN CERTIFICATE-----"))
}

// The reader takes any bytes without a fault, and what it takes it can check without one.
func FuzzParse(f *testing.F) {
	a := stamptest.New(f, stamptest.ECDSA, at)
	hash := hashOf("a block")
	f.Add(a.Token(f, hash, big.NewInt(1)))
	if reply, err := os.ReadFile("testdata/openssl-reply.tsr"); err == nil {
		if token, err := stamp.Granted(reply); err == nil {
			f.Add(token)
		}
		f.Add(reply)
	}
	f.Add([]byte{0x30, 0x00})
	check := stamp.Check{Imprint: hash, Chain: []*x509.Certificate{a.Root}, Now: start, Within: 5 * time.Minute}
	f.Fuzz(func(t *testing.T, data []byte) {
		if token, err := stamp.Granted(data); err == nil {
			_, _ = stamp.Parse(token)
		}
		is, err := stamp.Parse(data)
		if err != nil {
			return
		}
		_, _ = is.Verify(check)
	})
}
