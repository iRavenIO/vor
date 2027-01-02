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

// Statement is what a sender signs with its keys to show that it holds them.
type Statement struct {
	DeviceID, Nonce, Audience string
	Keys                      []SenderKey
	// previous are the ids of the keys that these replace.
	previous []string
	// signers are the ids of the keys that signed.
	signers []string
}

// KeyIDs are the ids of the new keys, in their order.
func (s Statement) KeyIDs() []string { return idsOf(s.Keys) }

// ReadStatement reads a signed key statement that was made for the installation at audience, with which a sender is
// enrolled. It has the two signatures of its own keys.
func ReadStatement(signed []byte, audience string) (Statement, error) {
	st, err := readStatement(signed)
	if err != nil || st.Audience != audience || len(st.previous) != 0 || !signedBy(signed, st, st.Keys) {
		return Statement{}, ErrStatement
	}
	return st, nil
}

// ReadKeyChange reads a signed key statement with which a sender goes from its old keys to others. It names the old ones,
// and both pairs signed it: who has one pair alone changes nothing. None of the new keys is an old one.
func ReadKeyChange(signed []byte, old []SenderKey) (Statement, error) {
	st, err := readStatement(signed)
	if err != nil || len(old) == 0 || !sameIDs(st.previous, idsOf(old)) ||
		slices.ContainsFunc(st.Keys, func(k SenderKey) bool { return slices.Contains(st.previous, k.ID) }) ||
		!signedBy(signed, st, old, st.Keys) {
		return Statement{}, ErrStatement
	}
	return st, nil
}

// readStatement reads the form of a statement. A statement goes into the ledger as it is and can never be taken out, so it
// has exactly the members of its form: nothing in it is a text of the caller's choice. Nothing here looks at a signature.
func readStatement(signed []byte) (Statement, error) {
	all, err := record.Parse(signed, MaxStatement)
	if err != nil {
		return Statement{}, ErrStatement
	}
	text := func(name string) string { s, _ := all.Get(name).Text(); return s }
	_, timed := all.Get("ts").Whole()
	st := Statement{DeviceID: text("device_id"), Nonce: text("nonce"), Audience: text("audience")}
	if !exactly(all, "audience", "device_id", "keys", "nonce", "previous", "schema", "signatures", "ts") ||
		text("schema") != statementSchema || !IsDeviceID(st.DeviceID) || !timed || all.Get("previous").Kind() != record.Array {
		return Statement{}, ErrStatement
	}
	if nonce, ok := bytesOf(all.Get("nonce")); !ok || len(nonce) != NonceBytes {
		return Statement{}, ErrStatement
	}
	var ok bool
	if st.Keys, ok = KeysOf(all.Get("keys")); !ok {
		return Statement{}, ErrStatement
	}
	for _, v := range all.Get("previous").Items() {
		id, ok := v.Text()
		if !ok {
			return Statement{}, ErrStatement
		}
		st.previous = append(st.previous, id)
	}
	for _, v := range all.Get("signatures").Items() {
		id, _ := v.Get("key_id").Text()
		st.signers = append(st.signers, id)
	}
	return st, nil
}

// signedBy is true when each of these pairs signed the statement, with both of its keys, and nobody else did.
func signedBy(signed []byte, st Statement, pairs ...[]SenderKey) bool {
	var ids []string
	for _, pair := range pairs {
		ids = append(ids, idsOf(pair)...)
	}
	if !sameIDs(st.signers, ids) {
		return false
	}
	for _, pair := range pairs {
		public := make([]record.PublicKey, len(pair))
		for i, k := range pair {
			var err error
			if public[i], err = record.NewPublicKey(k.Alg, k.Public); err != nil {
				return false
			}
		}
		// It asks for canonical bytes and for a good signature of each algorithm.
		if _, err := record.Open(record.PrefixKeyChange, signed, record.PolicyHybrid, record.KeysOf(public...)); err != nil {
			return false
		}
	}
	return true
}

func idsOf(keys []SenderKey) []string { return Sender{Keys: keys}.KeyIDs() }

func sameIDs(a, b []string) bool {
	return slices.Equal(slices.Sorted(slices.Values(a)), slices.Sorted(slices.Values(b)))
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
