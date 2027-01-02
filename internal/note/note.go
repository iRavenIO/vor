// Package note keeps the text that a person typed for an act, beside the ledger. The entry of the act holds only the hash of
// the text with a salt, so the text can be removed and nobody can guess it from the hash.
package note

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"io"
	"strings"
	"unicode/utf8"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
)

const (
	// sealKey is the key of the key service that seals the notes.
	sealKey = "odin-vor-notes"
	// MaxText is the longest text, in characters.
	MaxText = 2000

	saltSize = 32
	// Form is the number of the form of a note in forms.txt.
	Form = 1
)

// ErrText says that a text cannot be kept: it is empty, too long, or no text.
var ErrText = errors.New("note: the text cannot be kept")

// Objects is the working area of the object store.
type Objects interface {
	PutIfAbsent(ctx context.Context, key string, r io.Reader, size int64) (bool, error)
	Delete(ctx context.Context, key string) error
}

// Sealer seals a note. *sealer.Sealer is one.
type Sealer interface {
	Seal(ctx context.Context, key string, plain []byte, aad string) (string, error)
}

// Notes writes notes.
type Notes struct {
	Objects Objects
	Sealer  Sealer
	Clock   clock.Clock
	Tenant  string
}

// Note is what an entry says of a note.
type Note struct{ ID, Said string }

func key(id string) string { return Folder + id + ".note" }

// place is what a note is sealed for: its purpose and its full path, which names the ledger.
func (n *Notes) place(id string) string { return "vor_note/" + n.Tenant + "/vor/" + key(id) }

// Check tells whether a text can be kept.
func Check(text string) error {
	if strings.TrimSpace(text) == "" || !utf8.ValidString(text) || utf8.RuneCountInString(text) > MaxText {
		return ErrText
	}
	if _, err := record.TextValue(text).Canonical(); err != nil {
		return ErrText
	}
	return nil
}

func secret(salt, text string) []record.Member {
	return []record.Member{record.Field("salt", record.TextValue(salt)), record.Field("text", record.TextValue(text))}
}

// saidOf gives the hash that an entry holds of a note: that of an entry, over the canonical JSON {"salt","text"}.
func saidOf(salt, text string) (string, error) {
	hashed, err := record.ObjectValue(secret(salt, text)...).Canonical()
	if err != nil {
		return "", ErrText
	}
	return record.HashOf(hashed).String(), nil
}

// Put writes a note of the author with this reference. It must stand before the entry that names it. The
// errors hold neither the text nor the salt.
func (n *Notes) Put(ctx context.Context, author, text string) (Note, error) {
	if err := Check(text); err != nil {
		return Note{}, err
	}
	salt := make([]byte, saltSize)
	_, _ = rand.Read(salt) // never fails
	said, err := saidOf(base64.StdEncoding.EncodeToString(salt), text)
	if err != nil {
		return Note{}, err
	}
	is := Note{ID: ids.New("vnt"), Said: said}
	plain, err := record.ObjectValue(append(secret(base64.StdEncoding.EncodeToString(salt), text), record.Field("at", record.WholeValue(n.Clock.Now().UnixMicro())),
		record.Field("author", record.TextValue(author)), record.Field("id", record.TextValue(is.ID)))...).Canonical()
	if err != nil {
		return Note{}, ErrText
	}
	sealed, err := n.Sealer.Seal(ctx, sealKey, plain, n.place(is.ID))
	if err != nil {
		return Note{}, err
	}
	// Nobody else writes under this id. An object that is there is that of a first try whose answer was lost.
	_, err = n.Objects.PutIfAbsent(ctx, key(is.ID), strings.NewReader(sealed), int64(len(sealed)))
	return is, err
}

// Drop removes a note whose entry was refused.
func (n *Notes) Drop(ctx context.Context, is Note) error { return n.Objects.Delete(ctx, key(is.ID)) }
