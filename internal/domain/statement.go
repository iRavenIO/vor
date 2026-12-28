package domain

import (
	"encoding/base64"
	"errors"
	"regexp"
	"slices"
	"strings"

	"github.com/iRavenIO/aviary/go/record"
)

// MaxStatement is the largest signed statement that is read. Two keys and two signatures need about 12 KB.
const MaxStatement = 32 << 10

// NonceBytes is the size of the nonce of a challenge.
const NonceBytes = 32

const statementSchema = "aviary-key-change/v1"

// ErrStatement says that something is no statement with which a sender can be enrolled here.
var ErrStatement = errors.New("this is no key statement for this installation")

var deviceForm = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

// IsDeviceID is true for a UUID in lower case.
func IsDeviceID(text string) bool { return deviceForm.MatchString(text) }

// Statement is what a sender signs with both of its keys to show that it holds them.
type Statement struct {
	DeviceID, Nonce string
	Keys            []SenderKey
}

// ReadStatement reads a signed key statement that was made for the installation at audience. A statement goes into the
// ledger as it is and can never be taken out, so it has exactly the members of its form and the two signatures of its
// own keys: nothing in it is a text of the caller's choice.
func ReadStatement(signed []byte, audience string) (Statement, error) {
	all, err := record.Parse(signed, MaxStatement)
	if err != nil {
		return Statement{}, ErrStatement
	}
	text := func(name string) string { s, _ := all.Get(name).Text(); return s }
	_, timed := all.Get("ts").Whole()
	st := Statement{DeviceID: text("device_id"), Nonce: text("nonce")}
	if !exactly(all, "audience", "device_id", "keys", "nonce", "previous", "schema", "signatures", "ts") ||
		text("schema") != statementSchema || text("audience") != audience || !IsDeviceID(st.DeviceID) || !timed ||
		all.Get("previous").Kind() != record.Array || len(all.Get("previous").Items()) != 0 {
		return Statement{}, ErrStatement
	}
	if nonce, ok := bytesOf(all.Get("nonce")); !ok || len(nonce) != NonceBytes {
		return Statement{}, ErrStatement
	}
	keys, ok := KeysOf(all.Get("keys"))
	if !ok || len(all.Get("signatures").Items()) != len(keys) {
		return Statement{}, ErrStatement
	}
	public := make([]record.PublicKey, len(keys))
	for i, k := range keys {
		if public[i], err = record.NewPublicKey(k.Alg, k.Public); err != nil {
			return Statement{}, ErrStatement
		}
		signs := func(s record.Value) bool { id, _ := s.Get("key_id").Text(); return id == k.ID }
		if !slices.ContainsFunc(all.Get("signatures").Items(), signs) {
			return Statement{}, ErrStatement
		}
	}
	// It asks for canonical bytes and for a good signature of each algorithm.
	if _, err := record.Open(record.PrefixKeyChange, signed, record.PolicyHybrid, record.KeysOf(public...)); err != nil {
		return Statement{}, ErrStatement
	}
	st.Keys = keys
	return st, nil
}

// KeysOf reads the list of the public keys of a sender: one of each algorithm, each with the digest of its bytes. They
// are given by algorithm.
func KeysOf(list record.Value) ([]SenderKey, bool) {
	var out []SenderKey
	for _, v := range list.Items() {
		alg, _ := v.Get("alg").Text()
		id, _ := v.Get("key_id").Text()
		raw, ok := bytesOf(v.Get("public_key"))
		if !ok || !exactly(v, "alg", "key_id", "public_key") {
			return nil, false
		}
		out = append(out, SenderKey{Alg: alg, ID: id, Public: raw})
	}
	slices.SortFunc(out, func(a, b SenderKey) int { return strings.Compare(a.Alg, b.Alg) })
	return out, GoodKeys(out)
}

// GoodKeys is true for one key of each algorithm, in their order, each with the digest of its bytes as its id.
func GoodKeys(keys []SenderKey) bool {
	if len(keys) != 2 || keys[0].Alg != record.AlgECDSAP384 || keys[1].Alg != record.AlgMLDSA87 {
		return false
	}
	return !slices.ContainsFunc(keys, func(k SenderKey) bool {
		key, err := record.NewPublicKey(k.Alg, k.Public)
		return err != nil || key.ID() != k.ID
	})
}

func exactly(v record.Value, names ...string) bool {
	return v.Kind() == record.Object && len(v.Members()) == len(names) &&
		!slices.ContainsFunc(names, func(n string) bool { return v.Get(n).Kind() == record.Absent })
}

func bytesOf(v record.Value) ([]byte, bool) {
	text, ok := v.Text()
	b, err := base64.StdEncoding.DecodeString(text)
	return b, ok && err == nil && base64.StdEncoding.EncodeToString(b) == text
}
