// Package stamp asks an authority outside for a time stamp token over a hash (RFC 3161), and checks the token before
// anything is kept of it. It uses the standard library only.
package stamp

import (
	"bytes"
	"crypto"
	"crypto/sha1" // only for the older form of the attribute that names the signing certificate
	"crypto/sha256"
	"crypto/sha512"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"
)

// MaxBytes is the most that a request, an answer or a token may be.
const MaxBytes = 64 << 10

var (
	// ErrForm says that the bytes are no time stamp token that this reader takes.
	ErrForm = errors.New("stamp: not a time stamp token")
	// ErrImprint says that the token is over another hash than the one sent.
	ErrImprint = errors.New("stamp: the token is over another imprint")
	// ErrNonce says that the token does not answer this request.
	ErrNonce = errors.New("stamp: the token answers another request")
	// ErrSigner says that the signing certificate is not under the given chain.
	ErrSigner = errors.New("stamp: the signer is not under the given chain")
	// ErrUsage says that the signing certificate is not for time stamping.
	ErrUsage = errors.New("stamp: the certificate is not for time stamping")
	// ErrSignature says that the signature does not hold.
	ErrSignature = errors.New("stamp: the signature does not hold")
	// ErrTime says that the time of the token is too far from the clock.
	ErrTime = errors.New("stamp: the time of the token is too far from the clock")
)

func form(what string) error { return fmt.Errorf("%w: %s", ErrForm, what) }

var (
	oidSHA256 = asn1.ObjectIdentifier{2, 16, 840, 1, 101, 3, 4, 2, 1}
	oidSHA384 = asn1.ObjectIdentifier{2, 16, 840, 1, 101, 3, 4, 2, 2}
	oidSHA512 = asn1.ObjectIdentifier{2, 16, 840, 1, 101, 3, 4, 2, 3}

	oidSignedData    = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 7, 2}
	oidTSTInfo       = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 9, 16, 1, 4}
	oidContentType   = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 9, 3}
	oidMessageDigest = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 9, 4}
	oidSigningCert   = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 9, 16, 2, 12}
	oidSigningCertV2 = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 9, 16, 2, 47}
	oidExtKeyUsage   = asn1.ObjectIdentifier{2, 5, 29, 37}

	oidRSA       = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 1, 1}
	oidRSAPSS    = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 1, 10}
	oidRSASHA256 = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 1, 11}
	oidRSASHA384 = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 1, 12}
	oidRSASHA512 = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 1, 13}
	oidECKey     = asn1.ObjectIdentifier{1, 2, 840, 10045, 2, 1}
	oidECSHA256  = asn1.ObjectIdentifier{1, 2, 840, 10045, 4, 3, 2}
	oidECSHA384  = asn1.ObjectIdentifier{1, 2, 840, 10045, 4, 3, 3}
	oidECSHA512  = asn1.ObjectIdentifier{1, 2, 840, 10045, 4, 3, 4}
	oidEd25519   = asn1.ObjectIdentifier{1, 3, 101, 112}
)

const (
	tagSequence = asn1.TagSequence
	tagSet      = asn1.TagSet
)

// parts gives the elements that lie in the content of an element, one after the other.
func parts(content []byte) ([]asn1.RawValue, error) {
	var out []asn1.RawValue
	for len(content) > 0 {
		var v asn1.RawValue
		rest, err := asn1.Unmarshal(content, &v)
		if err != nil {
			return nil, form("an element does not read")
		}
		out, content = append(out, v), rest
	}
	return out, nil
}

// one reads bytes that hold exactly one element.
func one(der []byte) (asn1.RawValue, error) {
	var v asn1.RawValue
	rest, err := asn1.Unmarshal(der, &v)
	if err != nil || len(rest) > 0 {
		return v, form("not one element")
	}
	return v, nil
}

func universal(v asn1.RawValue, tag int) bool {
	return v.Class == asn1.ClassUniversal && v.Tag == tag && v.IsCompound == (tag == tagSequence || tag == tagSet)
}

func tagged(v asn1.RawValue, tag int) bool {
	return v.Class == asn1.ClassContextSpecific && v.Tag == tag
}

// inside gives the elements of a sequence or a set.
func inside(v asn1.RawValue, tag int) ([]asn1.RawValue, error) {
	if !universal(v, tag) {
		return nil, form("an element has another type")
	}
	return parts(v.Bytes)
}

func oidOf(v asn1.RawValue) (asn1.ObjectIdentifier, error) {
	var oid asn1.ObjectIdentifier
	if !universal(v, asn1.TagOID) {
		return nil, form("no name of an object")
	}
	if rest, err := asn1.Unmarshal(v.FullBytes, &oid); err != nil || len(rest) > 0 {
		return nil, form("no name of an object")
	}
	return oid, nil
}

func numberOf(v asn1.RawValue) (*big.Int, error) {
	n := new(big.Int)
	if !universal(v, asn1.TagInteger) {
		return nil, form("no number")
	}
	if rest, err := asn1.Unmarshal(v.FullBytes, &n); err != nil || len(rest) > 0 {
		return nil, form("no number")
	}
	return n, nil
}

func octets(v asn1.RawValue) ([]byte, error) {
	if !universal(v, asn1.TagOctetString) {
		return nil, form("no octet string")
	}
	return v.Bytes, nil
}

// algorithm reads an AlgorithmIdentifier and gives the name of the algorithm.
func algorithm(v asn1.RawValue) (asn1.ObjectIdentifier, error) {
	in, err := inside(v, tagSequence)
	if err != nil || len(in) < 1 || len(in) > 2 {
		return nil, form("no algorithm")
	}
	return oidOf(in[0])
}

func hashOf(oid asn1.ObjectIdentifier) (crypto.Hash, bool) {
	switch {
	case oid.Equal(oidSHA256):
		return crypto.SHA256, true
	case oid.Equal(oidSHA384):
		return crypto.SHA384, true
	case oid.Equal(oidSHA512):
		return crypto.SHA512, true
	}
	return 0, false
}

func sum(h crypto.Hash, data []byte) []byte {
	switch h {
	case crypto.SHA1:
		s := sha1.Sum(data)
		return s[:]
	case crypto.SHA256:
		s := sha256.Sum256(data)
		return s[:]
	case crypto.SHA384:
		s := sha512.Sum384(data)
		return s[:]
	}
	s := sha512.Sum512(data)
	return s[:]
}

// Token is what a time stamp token says, before anything of it is checked against a chain.
type Token struct {
	// Hash and Imprint are the algorithm and the hash that the token is over.
	Hash    asn1.ObjectIdentifier
	Imprint []byte
	// Time is the time that the authority gives.
	Time time.Time
	// Nonce is that of the request, or nil.
	Nonce *big.Int
	// Serial is the number that the authority gave the token.
	Serial *big.Int

	certificates []*x509.Certificate
	signer       signer
	info         []byte
}

// signer is the one SignerInfo of a token.
type signer struct {
	issuer    []byte
	serial    *big.Int
	keyID     []byte
	digest    crypto.Hash
	algorithm asn1.ObjectIdentifier
	// attributes is the set of signed attributes, as it is signed.
	attributes []byte
	signature  []byte
	// digested is the attribute with the hash of the content, and certHash with its algorithm names the certificate.
	digested []byte
	certHash []byte
	certAlg  crypto.Hash
}

// Parse reads a time stamp token. It checks the form and nothing else.
func Parse(der []byte) (*Token, error) {
	if len(der) > MaxBytes {
		return nil, form("too long")
	}
	outer, err := one(der)
	if err != nil {
		return nil, err
	}
	info, err := inside(outer, tagSequence)
	if err != nil || len(info) != 2 {
		return nil, form("no content info")
	}
	if oid, err := oidOf(info[0]); err != nil || !oid.Equal(oidSignedData) {
		return nil, form("no signed data")
	}
	if !tagged(info[1], 0) || !info[1].IsCompound {
		return nil, form("no signed data")
	}
	data, err := one(info[1].Bytes)
	if err != nil {
		return nil, err
	}
	in, err := inside(data, tagSequence)
	if err != nil || len(in) < 4 {
		return nil, form("no signed data")
	}
	if _, err := numberOf(in[0]); err != nil {
		return nil, err
	}
	if !universal(in[1], tagSet) {
		return nil, form("no digest algorithms")
	}
	t := &Token{}
	if t.info, err = content(in[2]); err != nil {
		return nil, err
	}
	rest := in[3:]
	if tagged(rest[0], 0) && rest[0].IsCompound {
		certs, err := parts(rest[0].Bytes)
		if err != nil {
			return nil, err
		}
		for _, c := range certs {
			// Another kind of certificate may lie here. It names nobody for this reader.
			if cert, err := x509.ParseCertificate(c.FullBytes); err == nil {
				t.certificates = append(t.certificates, cert)
			}
		}
		rest = rest[1:]
	}
	if len(rest) > 0 && tagged(rest[0], 1) {
		rest = rest[1:] // lists of revoked certificates
	}
	if len(rest) != 1 {
		return nil, form("no signers")
	}
	signers, err := inside(rest[0], tagSet)
	if err != nil || len(signers) != 1 {
		return nil, form("not one signer")
	}
	if t.signer, err = signerOf(signers[0]); err != nil {
		return nil, err
	}
	if err := t.read(); err != nil {
		return nil, err
	}
	return t, nil
}

// content gives the bytes of the TSTInfo that a token carries.
func content(v asn1.RawValue) ([]byte, error) {
	in, err := inside(v, tagSequence)
	if err != nil || len(in) != 2 {
		return nil, form("no content")
	}
	if oid, err := oidOf(in[0]); err != nil || !oid.Equal(oidTSTInfo) {
		return nil, form("the content is no time stamp")
	}
	if !tagged(in[1], 0) || !in[1].IsCompound {
		return nil, form("no content")
	}
	held, err := one(in[1].Bytes)
	if err != nil {
		return nil, err
	}
	return octets(held)
}

func signerOf(v asn1.RawValue) (signer, error) {
	var s signer
	in, err := inside(v, tagSequence)
	if err != nil || len(in) < 6 || len(in) > 7 {
		return s, form("no signer")
	}
	if _, err := numberOf(in[0]); err != nil {
		return s, err
	}
	switch {
	case universal(in[1], tagSequence):
		id, err := parts(in[1].Bytes)
		if err != nil || len(id) != 2 || !universal(id[0], tagSequence) {
			return s, form("no issuer and number")
		}
		s.issuer = id[0].FullBytes
		if s.serial, err = numberOf(id[1]); err != nil {
			return s, err
		}
	case tagged(in[1], 0) && !in[1].IsCompound && len(in[1].Bytes) > 0:
		s.keyID = in[1].Bytes
	default:
		return s, form("nobody is named as the signer")
	}
	digest, err := algorithm(in[2])
	if err != nil {
		return s, err
	}
	var ok bool
	if s.digest, ok = hashOf(digest); !ok {
		return s, form("a digest that is not taken")
	}
	// A time stamp is never signed without signed attributes: its content is no plain data.
	if !tagged(in[3], 0) || !in[3].IsCompound {
		return s, form("no signed attributes")
	}
	// What is signed is the set itself, with the tag of a set.
	s.attributes = append([]byte{asn1.TagSet | 0x20}, in[3].FullBytes[1:]...)
	if s.algorithm, err = algorithm(in[4]); err != nil {
		return s, err
	}
	if s.signature, err = octets(in[5]); err != nil {
		return s, err
	}
	if len(in) == 7 && !tagged(in[6], 1) {
		return s, form("no signer")
	}
	attributes, err := parts(in[3].Bytes)
	if err != nil {
		return s, err
	}
	seen := map[string]bool{}
	for _, a := range attributes {
		pair, err := inside(a, tagSequence)
		if err != nil || len(pair) != 2 {
			return s, form("no attribute")
		}
		name, err := oidOf(pair[0])
		if err != nil {
			return s, err
		}
		values, err := inside(pair[1], tagSet)
		if err != nil {
			return s, err
		}
		if seen[name.String()] {
			return s, form("an attribute comes twice")
		}
		seen[name.String()] = true
		v1, v2 := name.Equal(oidSigningCert), name.Equal(oidSigningCertV2)
		if !name.Equal(oidContentType) && !name.Equal(oidMessageDigest) && !v1 && !v2 {
			continue
		}
		if len(values) != 1 {
			return s, form("an attribute has not one value")
		}
		switch {
		case name.Equal(oidContentType):
			if oid, err := oidOf(values[0]); err != nil || !oid.Equal(oidTSTInfo) {
				return s, form("the signed type is no time stamp")
			}
		case name.Equal(oidMessageDigest):
			if s.digested, err = octets(values[0]); err != nil {
				return s, err
			}
		// The newer form counts when both are there.
		case v2 || s.certHash == nil:
			hash, alg, err := named(values[0], v2)
			if err != nil {
				return s, err
			}
			s.certHash, s.certAlg = hash, alg
		}
	}
	if !seen[oidContentType.String()] || s.digested == nil || s.certHash == nil {
		return s, form("a signed attribute is missing")
	}
	return s, nil
}

// named reads the attribute that names the signing certificate, and gives the hash of the first certificate in it.
func named(v asn1.RawValue, v2 bool) ([]byte, crypto.Hash, error) {
	in, err := inside(v, tagSequence)
	if err != nil || len(in) < 1 {
		return nil, 0, form("no signing certificate")
	}
	ids, err := inside(in[0], tagSequence)
	if err != nil || len(ids) < 1 {
		return nil, 0, form("no signing certificate")
	}
	id, err := inside(ids[0], tagSequence)
	if err != nil || len(id) < 1 {
		return nil, 0, form("no signing certificate")
	}
	alg := crypto.SHA1
	if v2 {
		alg = crypto.SHA256
		if universal(id[0], tagSequence) {
			oid, err := algorithm(id[0])
			if err != nil {
				return nil, 0, err
			}
			var ok bool
			if alg, ok = hashOf(oid); !ok {
				return nil, 0, form("a digest that is not taken")
			}
			id = id[1:]
		}
	}
	if len(id) < 1 {
		return nil, 0, form("no signing certificate")
	}
	hash, err := octets(id[0])
	if err != nil || len(hash) != alg.Size() {
		return nil, 0, form("no signing certificate")
	}
	return hash, alg, nil
}

// read reads the TSTInfo.
func (t *Token) read() error {
	outer, err := one(t.info)
	if err != nil {
		return err
	}
	in, err := inside(outer, tagSequence)
	if err != nil || len(in) < 5 {
		return form("no time stamp")
	}
	if version, err := numberOf(in[0]); err != nil || version.Cmp(big.NewInt(1)) != 0 {
		return form("another version")
	}
	if _, err := oidOf(in[1]); err != nil {
		return err
	}
	imprint, err := inside(in[2], tagSequence)
	if err != nil || len(imprint) != 2 {
		return form("no imprint")
	}
	if t.Hash, err = algorithm(imprint[0]); err != nil {
		return err
	}
	if t.Imprint, err = octets(imprint[1]); err != nil {
		return err
	}
	if t.Serial, err = numberOf(in[3]); err != nil {
		return err
	}
	if t.Time, err = timeOf(in[4]); err != nil {
		return err
	}
	for _, v := range in[5:] {
		switch {
		case universal(v, asn1.TagInteger):
			if t.Nonce, err = numberOf(v); err != nil {
				return err
			}
		case tagged(v, 1):
			// An extension that must be understood, and that this reader does not know.
			extensions, err := parts(v.Bytes)
			if err != nil {
				return err
			}
			for _, e := range extensions {
				in, err := inside(e, tagSequence)
				if err != nil {
					return err
				}
				if len(in) == 3 && universal(in[1], asn1.TagBoolean) && len(in[1].Bytes) == 1 && in[1].Bytes[0] != 0 {
					return form("an extension that must be understood")
				}
			}
		}
	}
	return nil
}

// timeOf reads a GeneralizedTime as RFC 3161 writes it: in UTC, with a fraction of a second or without.
func timeOf(v asn1.RawValue) (time.Time, error) {
	text := string(v.Bytes)
	if !universal(v, asn1.TagGeneralizedTime) || !strings.HasSuffix(text, "Z") {
		return time.Time{}, form("no time")
	}
	whole, fraction, has := strings.Cut(strings.TrimSuffix(text, "Z"), ".")
	at, err := time.Parse("20060102150405", whole)
	if err != nil || at.Format("20060102150405") != whole {
		return time.Time{}, form("no time")
	}
	if !has {
		return at, nil
	}
	if fraction == "" || len(fraction) > 9 || strings.HasSuffix(fraction, "0") {
		return time.Time{}, form("no time")
	}
	n, err := strconv.ParseUint(fraction, 10, 32)
	if err != nil || strings.TrimLeft(fraction, "0123456789") != "" {
		return time.Time{}, form("no time")
	}
	for range 9 - len(fraction) {
		n *= 10
	}
	return at.Add(time.Duration(n)), nil
}

// Check is what a token is held against.
type Check struct {
	// Imprint is the SHA-384 hash that was sent, and Nonce the number of the request, or nil.
	Imprint []byte
	Nonce   *big.Int
	// Chain are the certificates of the authority that the owner gave. Each of them is trusted. Pins are SHA-384 hashes
	// of certificates: one that the token brings along and that has such a hash is trusted as well.
	Chain []*x509.Certificate
	Pins  [][]byte
	// Now is the clock of Vör, and Within how far the time of the token may be from it.
	Now    time.Time
	Within time.Duration
}

// Verify holds the token against c, and gives the certificate that signed it.
func (t *Token) Verify(c Check) (*x509.Certificate, error) {
	if !t.Hash.Equal(oidSHA384) || !bytes.Equal(t.Imprint, c.Imprint) {
		return nil, ErrImprint
	}
	if c.Nonce != nil && (t.Nonce == nil || t.Nonce.Cmp(c.Nonce) != 0) {
		return nil, ErrNonce
	}
	trusted := append([]*x509.Certificate{}, c.Chain...)
	for _, sent := range t.certificates {
		hash := sha512.Sum384(sent.Raw)
		if slices.ContainsFunc(c.Pins, func(pin []byte) bool { return bytes.Equal(pin, hash[:]) }) {
			trusted = append(trusted, sent)
		}
	}
	cert := t.signedBy(c.Chain)
	if cert == nil {
		return nil, ErrSigner
	}
	if !bytes.Equal(sum(t.signer.certAlg, cert.Raw), t.signer.certHash) {
		return nil, ErrSigner
	}
	roots, between := x509.NewCertPool(), x509.NewCertPool()
	for _, given := range trusted {
		roots.AddCert(given)
	}
	for _, sent := range t.certificates {
		between.AddCert(sent)
	}
	// The certificate must have been good at the time that the token names.
	if _, err := cert.Verify(x509.VerifyOptions{Roots: roots, Intermediates: between, CurrentTime: t.Time,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageTimeStamping}}); err != nil {
		var invalid x509.CertificateInvalidError
		if errors.As(err, &invalid) && invalid.Reason == x509.IncompatibleUsage {
			return nil, ErrUsage
		}
		return nil, ErrSigner
	}
	if !stamps(cert) {
		return nil, ErrUsage
	}
	if !bytes.Equal(sum(t.signer.digest, t.info), t.signer.digested) {
		return nil, ErrSignature
	}
	algorithm, ok := t.signer.signed(cert)
	if !ok || cert.CheckSignature(algorithm, t.signer.attributes, t.signer.signature) != nil {
		return nil, ErrSignature
	}
	if off := t.Time.Sub(c.Now); off > c.Within || off < -c.Within {
		return nil, ErrTime
	}
	return cert, nil
}

// signedBy finds the certificate that the signer names, in the token or in the given chain.
func (t *Token) signedBy(chain []*x509.Certificate) *x509.Certificate {
	for _, cert := range append(append([]*x509.Certificate{}, t.certificates...), chain...) {
		if t.signer.keyID != nil {
			if bytes.Equal(cert.SubjectKeyId, t.signer.keyID) {
				return cert
			}
			continue
		}
		if bytes.Equal(cert.RawIssuer, t.signer.issuer) && cert.SerialNumber.Cmp(t.signer.serial) == 0 {
			return cert
		}
	}
	return nil
}

// stamps tells whether a certificate is for time stamping and for nothing else, and says that this must be understood.
func stamps(cert *x509.Certificate) bool {
	if len(cert.ExtKeyUsage) != 1 || cert.ExtKeyUsage[0] != x509.ExtKeyUsageTimeStamping || len(cert.UnknownExtKeyUsage) != 0 {
		return false
	}
	for _, e := range cert.Extensions {
		if e.Id.Equal(oidExtKeyUsage) {
			return e.Critical
		}
	}
	return false
}

// signed gives the algorithm of the signature, which the signature and the digest name together.
func (s signer) signed(cert *x509.Certificate) (x509.SignatureAlgorithm, bool) {
	by := func(sha256, sha384, sha512 x509.SignatureAlgorithm) (x509.SignatureAlgorithm, bool) {
		switch s.digest {
		case crypto.SHA256:
			return sha256, true
		case crypto.SHA384:
			return sha384, true
		case crypto.SHA512:
			return sha512, true
		}
		return 0, false
	}
	is := func(oid asn1.ObjectIdentifier, h crypto.Hash) bool { return s.algorithm.Equal(oid) && s.digest == h }
	switch {
	case s.algorithm.Equal(oidRSA), is(oidRSASHA256, crypto.SHA256), is(oidRSASHA384, crypto.SHA384), is(oidRSASHA512, crypto.SHA512):
		return by(x509.SHA256WithRSA, x509.SHA384WithRSA, x509.SHA512WithRSA)
	case s.algorithm.Equal(oidRSAPSS):
		return by(x509.SHA256WithRSAPSS, x509.SHA384WithRSAPSS, x509.SHA512WithRSAPSS)
	case s.algorithm.Equal(oidECKey), is(oidECSHA256, crypto.SHA256), is(oidECSHA384, crypto.SHA384), is(oidECSHA512, crypto.SHA512):
		return by(x509.ECDSAWithSHA256, x509.ECDSAWithSHA384, x509.ECDSAWithSHA512)
	case s.algorithm.Equal(oidEd25519) && cert.PublicKeyAlgorithm == x509.Ed25519:
		return x509.PureEd25519, true
	}
	return 0, false
}

// request is a TimeStampReq.
type request struct {
	Version int
	Imprint imprint
	Nonce   *big.Int
	CertReq bool
}

type imprint struct {
	Algorithm pkix.AlgorithmIdentifier
	Hashed    []byte
}

// Request makes the request for a token over a SHA-384 hash. The authority is asked to send its certificate along.
func Request(hash []byte, nonce *big.Int) ([]byte, error) {
	if len(hash) != sha512.Size384 || nonce == nil || nonce.Sign() <= 0 {
		return nil, form("no request")
	}
	return asn1.Marshal(request{Version: 1, Nonce: nonce, CertReq: true,
		Imprint: imprint{Algorithm: pkix.AlgorithmIdentifier{Algorithm: oidSHA384, Parameters: asn1.NullRawValue}, Hashed: hash}})
}

// Granted reads the answer of an authority, and gives the token when one was granted.
func Granted(answer []byte) ([]byte, error) {
	if len(answer) > MaxBytes {
		return nil, form("too long")
	}
	outer, err := one(answer)
	if err != nil {
		return nil, err
	}
	in, err := inside(outer, tagSequence)
	if err != nil || len(in) < 1 || len(in) > 2 {
		return nil, form("no answer")
	}
	status, err := inside(in[0], tagSequence)
	if err != nil || len(status) < 1 {
		return nil, form("no status")
	}
	// 0 is granted, and 1 granted with a change that the checks of the token find.
	if n, err := numberOf(status[0]); err != nil || !n.IsInt64() || n.Int64() < 0 || n.Int64() > 1 {
		return nil, form("not granted")
	}
	if len(in) != 2 {
		return nil, form("no token")
	}
	return in[1].FullBytes, nil
}
