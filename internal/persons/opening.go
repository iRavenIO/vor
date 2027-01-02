// Package persons gives each person and each key a reference, and keeps what the reference stands for beside the ledger.
//
// The ledger holds the reference and a commitment: the hash of the id, the kind, the name and a salt. These four are the
// opening. It lies sealed in the object store and can be destroyed, which is how a person is erased.
//
// An opening proves the name that Vör committed to on the day of the act, and that nobody changed it since. It does not
// prove who it was: Vör wrote the entry from the token that it was shown, and whoever holds the receipt keys can write an
// entry with any name. Only records outside Vör stand against that.
package persons

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/sealer"
)

const (
	// sealKey is the key of the key service that seals the openings and the key of the lookups.
	sealKey = "odin-vor-persons"

	folder   = "who/"
	prefix   = "vp"
	saltSize = 32
	// OpeningForm is the number of the form of an opening in forms.txt.
	OpeningForm = 1
	// commitPart is how much of the commitment is in the name of an opening.
	commitPart = 16
	hashPrefix = "sha384:"

	maxID     = 256
	maxName   = 1024
	maxObject = 32 << 10
	maxNumber = 999_999
)

// The kinds of an actor that has a reference.
const (
	KindPerson = "person"
	KindKey    = "key"
)

var (
	// ErrRefused says that something is no person: it has no id, no known kind, or a name that cannot be kept.
	ErrRefused = errors.New("persons: this is no person")
	// ErrNotOpened says that there is no opening: the person was erased, or the object is gone. It is no fault of the ledger.
	ErrNotOpened = errors.New("persons: actor not opened")
	// ErrDiffers says that an opening is not the one that the ledger commits to.
	ErrDiffers = errors.New("persons: an opening does not match its commitment")
	// ErrNoTombstone says that the ledger does not say that the person is erased.
	ErrNoTombstone = errors.New("persons: the reference has no tombstone")
	// ErrUnavailable says that a store or the key service did not answer.
	ErrUnavailable = errors.New("persons: a store is not available")
)

func unavailable(err error) error { return fmt.Errorf("%w: %w", ErrUnavailable, err) }

// Person is who acts: Heimdall's id, the kind, and the name as it is shown today.
type Person struct{ ID, Kind, Name string }

// The errors name no value, so that no id and no name comes into a log.
func (p Person) check() error {
	if p.ID == "" || len(p.ID) > maxID || len(p.Name) > maxName || (p.Kind != KindPerson && p.Kind != KindKey) {
		return ErrRefused
	}
	if _, err := record.ArrayValue(record.TextValue(p.ID), record.TextValue(p.Name)).Canonical(); err != nil {
		return ErrRefused
	}
	return nil
}

// newRef makes a reference. Unlike other ids it says nothing about its time.
func newRef() string {
	const alphabet = "0123456789abcdefghjkmnpqrstvwxyz"
	b := make([]byte, 26)
	_, _ = rand.Read(b) // never fails
	b[0] %= 8           // a ULID has 128 bits, and 26 characters have 130
	for i := range b {
		b[i] = alphabet[b[i]%32]
	}
	return prefix + "_" + string(b)
}

// openingOf gives the canonical JSON that is hashed and sealed.
func openingOf(p Person, salt []byte) ([]byte, error) {
	return record.ObjectValue(
		record.Field("id", record.TextValue(p.ID)),
		record.Field("kind", record.TextValue(p.Kind)),
		record.Field("name", record.TextValue(p.Name)),
		record.Field("salt", record.TextValue(base64.StdEncoding.EncodeToString(salt))),
	).Canonical()
}

// object is an opening in the store. Its name says its place in the order and which commitment it opens. So two openings
// never have one name, and an opening is written once.
type object struct {
	name     string
	ref      string
	number   int
	part     string
	modified time.Time
}

func objectName(ref string, number int, commit string) string {
	return fmt.Sprintf("%s%s/%06d-%s.who", folder, ref, number, partOf(commit))
}

func partOf(commit string) string {
	hex := strings.TrimPrefix(commit, hashPrefix)
	return hex[:min(commitPart, len(hex))]
}

var nameForm = regexp.MustCompile(`^who/(vp_[0-9a-z]{26})/([0-9]{6})-([0-9a-f]{16})\.who$`)

func objectOf(o blob.Object) (object, bool) {
	parts := nameForm.FindStringSubmatch(o.Key)
	if parts == nil || !ids.Valid(parts[1], prefix) {
		return object{}, false
	}
	number, err := strconv.Atoi(parts[2])
	return object{name: o.Key, ref: parts[1], number: number, part: parts[3], modified: o.Modified}, err == nil
}

// list gives the openings of one reference, or of all with an empty one, in the order of their names.
func (s *Persons) list(ctx context.Context, ref string) ([]object, error) {
	where, last := folder, ""
	if ref != "" {
		where += ref + "/"
	}
	var out []object
	for {
		page, err := s.o.Objects.List(ctx, where, last)
		if err != nil {
			return nil, unavailable(err)
		}
		if len(page) == 0 {
			return out, nil
		}
		for _, o := range page {
			if got, ok := objectOf(o); ok {
				out = append(out, got)
			}
		}
		last = page[len(page)-1].Key
	}
}

// place is what an opening is sealed for: its purpose and its full path, which names the ledger.
func (s *Persons) place(name string) string { return "vor_person/" + s.o.Tenant + "/vor/" + name }

// write seals an opening and keeps it under the next number.
func (s *Persons) write(ctx context.Context, ref string, number int, p Person) (object, string, error) {
	if number > maxNumber {
		return object{}, "", ErrRefused
	}
	salt := make([]byte, saltSize)
	_, _ = rand.Read(salt) // never fails
	clearForm, err := openingOf(p, salt)
	if err != nil {
		return object{}, "", ErrRefused
	}
	defer clear(clearForm)
	commit := record.HashOf(clearForm).String()
	o := object{name: objectName(ref, number, commit), ref: ref, number: number, part: partOf(commit)}
	sealed, err := s.o.Sealer.Seal(ctx, sealKey, clearForm, s.place(o.name))
	if err != nil {
		return object{}, "", unavailable(err)
	}
	_, putErr := s.o.Objects.PutIfAbsent(ctx, o.name, strings.NewReader(sealed), int64(len(sealed)))
	// The answer to the write can be lost. What stands in the store decides, and no commitment goes into the ledger before
	// its opening was read back.
	got, back, err := s.open(ctx, o)
	switch {
	case putErr != nil && err != nil:
		return object{}, "", unavailable(putErr)
	case errors.Is(err, ErrUnavailable):
		return object{}, "", err
	case err != nil || got != p || back != commit:
		return object{}, "", unavailable(errors.New("an opening is not what was written"))
	}
	return o, commit, nil
}

// open reads an opening and gives the person and the commitment that the opening itself has.
func (s *Persons) open(ctx context.Context, o object) (Person, string, error) {
	p, v, err := s.unseal(ctx, o)
	if err != nil {
		return Person{}, "", err
	}
	line, err := v.Canonical()
	return p, record.HashOf(line).String(), err
}

// unseal reads an opening and gives the person and the object that the commitment is the hash of.
func (s *Persons) unseal(ctx context.Context, o object) (Person, record.Value, error) {
	body, err := s.o.Objects.Get(ctx, o.name)
	if errs.Is(err, "not_found") {
		return Person{}, record.Value{}, ErrNotOpened
	}
	if err != nil {
		return Person{}, record.Value{}, unavailable(err)
	}
	defer func() { _ = body.Close() }()
	sealed, err := io.ReadAll(io.LimitReader(body, maxObject+1))
	if err != nil {
		return Person{}, record.Value{}, unavailable(err)
	}
	if len(sealed) > maxObject {
		return Person{}, record.Value{}, ErrDiffers
	}
	clearForm, err := s.o.Sealer.Open(ctx, sealKey, string(sealed), s.place(o.name))
	if errors.Is(err, sealer.ErrOpen) {
		return Person{}, record.Value{}, ErrDiffers
	}
	if err != nil {
		return Person{}, record.Value{}, unavailable(err)
	}
	defer clear(clearForm)
	v, err := record.Parse(clearForm, maxObject)
	if err != nil {
		return Person{}, record.Value{}, ErrDiffers
	}
	var p Person
	p.ID, _ = v.Get("id").Text()
	p.Kind, _ = v.Get("kind").Text()
	p.Name, _ = v.Get("name").Text()
	text, _ := v.Get("salt").Text()
	salt, err := base64.StdEncoding.DecodeString(text)
	if err != nil || len(salt) != saltSize {
		return Person{}, record.Value{}, ErrDiffers
	}
	again, err := openingOf(p, salt)
	if err != nil || !bytes.Equal(again, clearForm) || partOf(record.HashOf(clearForm).String()) != o.part {
		return Person{}, record.Value{}, ErrDiffers
	}
	return p, v, nil
}

// remove deletes objects until none is there.
func (s *Persons) remove(ctx context.Context, objects []object) error {
	for _, o := range objects {
		if err := s.o.Objects.Delete(ctx, o.name); err != nil {
			return unavailable(err)
		}
	}
	return nil
}

// matching gives the object that opens a commitment.
func matching(objects []object, commit string) (object, bool) {
	i := slices.IndexFunc(objects, func(o object) bool { return o.part == partOf(commit) })
	if i < 0 {
		return object{}, false
	}
	return objects[i], true
}

// Openings gives the openings of a reference as they are hashed, the oldest first, and none for one who was erased. It
// needs only the objects, the sealer and the tenant.
func (s *Persons) Openings(ctx context.Context, ref string) ([]record.Value, error) {
	objects, err := s.list(ctx, ref)
	if err != nil {
		return nil, err
	}
	var out []record.Value
	for _, o := range objects {
		_, v, err := s.unseal(ctx, o)
		if errors.Is(err, ErrNotOpened) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}
