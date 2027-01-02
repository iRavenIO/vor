// Package stamptest is a small time stamp authority for tests. It signs what it is told to, right or wrong.
package stamptest

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/pem"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

var (
	oidSHA256        = asn1.ObjectIdentifier{2, 16, 840, 1, 101, 3, 4, 2, 1}
	oidSHA384        = asn1.ObjectIdentifier{2, 16, 840, 1, 101, 3, 4, 2, 2}
	oidSHA512        = asn1.ObjectIdentifier{2, 16, 840, 1, 101, 3, 4, 2, 3}
	oidSignedData    = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 7, 2}
	oidTSTInfo       = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 9, 16, 1, 4}
	oidContentType   = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 9, 3}
	oidMessageDigest = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 9, 4}
	oidSigningCertV2 = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 9, 16, 2, 47}
	oidRSA           = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 1, 1}
	oidECSHA256      = asn1.ObjectIdentifier{1, 2, 840, 10045, 4, 3, 2}
	oidEd25519       = asn1.ObjectIdentifier{1, 3, 101, 112}
	oidPolicy        = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 55555, 1}
)

// Kinds of keys that an authority can sign with.
const (
	ECDSA   = "ecdsa"
	RSA     = "rsa"
	Ed25519 = "ed25519"
)

// Authority is a root and a signing certificate under it.
type Authority struct {
	Root, Cert *x509.Certificate
	key        crypto.Signer
	kind       string

	mu     sync.Mutex
	serial int64
	// Now gives the time that the tokens name. Change and Away are set by a test to make the authority answer wrongly, or
	// not at all.
	Now    func() time.Time
	Change func(*Answer)
	Away   bool
	Asked  int
}

// Answer is what a token will say. A test changes it to get a token that must be refused.
type Answer struct {
	Imprint []byte
	Nonce   *big.Int
	Time    time.Time
	// Signer signs in place of the authority, when set.
	Signer *Authority
	// NoCertificate leaves the signing certificate out of the token, and Damage changes a byte of the signature.
	NoCertificate, Damage bool
}

func keyOf(t testing.TB, kind string) crypto.Signer {
	t.Helper()
	var key crypto.Signer
	var err error
	switch kind {
	case RSA:
		key, err = rsa.GenerateKey(rand.Reader, 2048)
	case Ed25519:
		_, key, err = ed25519.GenerateKey(rand.Reader)
	default:
		key, err = ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	}
	require.NoError(t, err)
	return key
}

// Usage says what the signing certificate may do.
type Usage struct {
	// Other gives it another use than time stamping, Both a second use beside it, and Soft a use that need not be understood.
	Other, Both, Soft bool
	// From and Until are the time the certificate is good. Zero values are a year ago and ten years from now.
	From, Until time.Time
}

// New makes an authority with a signing certificate for time stamping.
func New(t testing.TB, kind string, now func() time.Time) *Authority {
	return NewWith(t, kind, now, Usage{})
}

// NewWith makes an authority whose signing certificate has the given use.
func NewWith(t testing.TB, kind string, now func() time.Time, u Usage) *Authority {
	t.Helper()
	if u.From.IsZero() {
		u.From = now().AddDate(-1, 0, 0)
	}
	if u.Until.IsZero() {
		u.Until = now().AddDate(10, 0, 0)
	}
	rootKey := keyOf(t, ECDSA)
	rootForm := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Test root"},
		NotBefore: now().AddDate(-2, 0, 0), NotAfter: now().AddDate(20, 0, 0), IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign}
	rootDER, err := x509.CreateCertificate(rand.Reader, rootForm, rootForm, rootKey.Public(), rootKey)
	require.NoError(t, err)
	root, err := x509.ParseCertificate(rootDER)
	require.NoError(t, err)

	key := keyOf(t, kind)
	usages := []asn1.ObjectIdentifier{{1, 3, 6, 1, 5, 5, 7, 3, 8}}
	if u.Other {
		usages = []asn1.ObjectIdentifier{{1, 3, 6, 1, 5, 5, 7, 3, 1}}
	}
	if u.Both {
		usages = append(usages, asn1.ObjectIdentifier{1, 3, 6, 1, 5, 5, 7, 3, 3})
	}
	usage, err := asn1.Marshal(usages)
	require.NoError(t, err)
	form := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "Test time stamps"},
		NotBefore: u.From, NotAfter: u.Until, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtraExtensions: []pkix.Extension{{Id: asn1.ObjectIdentifier{2, 5, 29, 37}, Critical: !u.Soft, Value: usage}}}
	der, err := x509.CreateCertificate(rand.Reader, form, root, key.Public(), rootKey)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return &Authority{Root: root, Cert: cert, key: key, kind: kind, Now: now}
}

// PEM gives certificates as the setting takes them.
func PEM(certs ...*x509.Certificate) string {
	var out []byte
	for _, c := range certs {
		out = append(out, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: c.Raw})...)
	}
	return string(out)
}

type (
	algorithm struct {
		Algorithm  asn1.ObjectIdentifier
		Parameters asn1.RawValue `asn1:"optional"`
	}
	imprint struct {
		Algorithm algorithm
		Hashed    []byte
	}
	query struct {
		Version int
		Imprint imprint
		Nonce   *big.Int `asn1:"optional"`
		CertReq bool     `asn1:"optional"`
	}
	info struct {
		Version int
		Policy  asn1.ObjectIdentifier
		Imprint imprint
		Serial  *big.Int
		Time    time.Time `asn1:"generalized"`
		Nonce   *big.Int  `asn1:"optional"`
	}
	attribute struct {
		Type   asn1.ObjectIdentifier
		Values []asn1.RawValue `asn1:"set"`
	}
	issuerAndSerial struct {
		Issuer asn1.RawValue
		Serial *big.Int
	}
	signerInfo struct {
		Version   int
		ID        issuerAndSerial
		Digest    algorithm
		Signed    asn1.RawValue
		Algorithm algorithm
		Signature []byte
	}
	content struct {
		Type asn1.ObjectIdentifier
		Held []byte `asn1:"explicit,tag:0"`
	}
	signedData struct {
		Version      int
		Digests      []algorithm `asn1:"set"`
		Content      content
		Certificates asn1.RawValue `asn1:"optional"`
		Signers      []signerInfo  `asn1:"set"`
	}
	contentInfo struct {
		Type asn1.ObjectIdentifier
		Held asn1.RawValue
	}
	certID struct {
		Hash []byte
	}
	signingCert struct {
		Certs []certID
	}
	status struct {
		Status int
	}
	reply struct {
		Status status
		Token  asn1.RawValue `asn1:"optional"`
	}
)

func raw(t testing.TB, v any) asn1.RawValue {
	t.Helper()
	der, err := asn1.Marshal(v)
	require.NoError(t, err)
	return asn1.RawValue{FullBytes: der}
}

// Token makes a token over a SHA-384 hash, as the authority is set to answer.
func (a *Authority) Token(t testing.TB, hash []byte, nonce *big.Int) []byte {
	t.Helper()
	a.mu.Lock()
	a.serial++
	is := Answer{Imprint: hash, Nonce: nonce, Time: a.Now().UTC().Truncate(time.Second)}
	if a.Change != nil {
		a.Change(&is)
	}
	serial := a.serial
	a.mu.Unlock()
	by := a
	if is.Signer != nil {
		by = is.Signer
	}
	tst, err := asn1.Marshal(info{Version: 1, Policy: oidPolicy, Imprint: imprint{Algorithm: algorithm{Algorithm: oidSHA384}, Hashed: is.Imprint},
		Serial: big.NewInt(serial), Time: is.Time, Nonce: is.Nonce})
	require.NoError(t, err)

	digest, digestOID, sigOID, opts := sha256.Sum256(tst), oidSHA256, oidECSHA256, crypto.Hash(crypto.SHA256)
	hashed := digest[:]
	switch by.kind {
	case RSA:
		s := sha512.Sum384(tst)
		hashed, digestOID, sigOID, opts = s[:], oidSHA384, oidRSA, crypto.SHA384
	case Ed25519:
		s := sha512.Sum512(tst)
		hashed, digestOID, sigOID, opts = s[:], oidSHA512, oidEd25519, crypto.Hash(0)
	}
	named := sha256.Sum256(by.Cert.Raw)
	attributes, err := asn1.MarshalWithParams([]attribute{
		{Type: oidContentType, Values: []asn1.RawValue{raw(t, oidTSTInfo)}},
		{Type: oidMessageDigest, Values: []asn1.RawValue{raw(t, hashed)}},
		{Type: oidSigningCertV2, Values: []asn1.RawValue{raw(t, signingCert{Certs: []certID{{Hash: named[:]}}})}},
	}, "set")
	require.NoError(t, err)
	message := attributes
	if opts != 0 {
		h := opts.New()
		h.Write(attributes)
		message = h.Sum(nil)
	}
	signature, err := by.key.Sign(rand.Reader, message, opts)
	require.NoError(t, err)
	if is.Damage {
		signature[len(signature)-1] ^= 1
	}
	signed := append([]byte{0xa0}, attributes[1:]...)
	data := signedData{Version: 3, Digests: []algorithm{{Algorithm: digestOID}}, Content: content{Type: oidTSTInfo, Held: tst},
		Signers: []signerInfo{{Version: 1, ID: issuerAndSerial{Issuer: asn1.RawValue{FullBytes: by.Cert.RawIssuer}, Serial: by.Cert.SerialNumber},
			Digest: algorithm{Algorithm: digestOID}, Signed: asn1.RawValue{FullBytes: signed}, Algorithm: algorithm{Algorithm: sigOID},
			Signature: signature}}}
	if !is.NoCertificate {
		data.Certificates = asn1.RawValue{Class: asn1.ClassContextSpecific, Tag: 0, IsCompound: true, Bytes: by.Cert.Raw}
	}
	token, err := asn1.Marshal(contentInfo{Type: oidSignedData,
		Held: asn1.RawValue{Class: asn1.ClassContextSpecific, Tag: 0, IsCompound: true, Bytes: raw(t, data).FullBytes}})
	require.NoError(t, err)
	return token
}

// ServeHTTP answers a request as RFC 3161 says, over HTTP.
func (a *Authority) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	a.Asked++
	away := a.Away
	a.mu.Unlock()
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	var q query
	if away {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if err != nil || r.Method != http.MethodPost || r.Header.Get("Content-Type") != "application/timestamp-query" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if rest, err := asn1.Unmarshal(body, &q); err != nil || len(rest) > 0 || !q.Imprint.Algorithm.Algorithm.Equal(oidSHA384) || !q.CertReq {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	t := &fatal{}
	token := a.Token(t, q.Imprint.Hashed, q.Nonce)
	out, err := asn1.Marshal(reply{Token: asn1.RawValue{FullBytes: token}})
	if err != nil || t.failed {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/timestamp-reply")
	_, _ = w.Write(out)
}

// fatal stands in for a test inside a handler, where a test must not be ended.
type fatal struct {
	testing.TB
	failed bool
}

func (f *fatal) Helper()               {}
func (f *fatal) Errorf(string, ...any) { f.failed = true }
func (f *fatal) FailNow()              { f.failed = true }
func (f *fatal) Fatalf(string, ...any) { f.failed = true }

// Serve starts the authority over TLS. It gives the address and what a client needs to trust it.
func (a *Authority) Serve(t testing.TB) (string, http.RoundTripper) {
	t.Helper()
	server := httptest.NewTLSServer(a)
	t.Cleanup(server.Close)
	return server.URL, server.Client().Transport
}
