package note

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"strings"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/errs"
)

// maxObject is more than any note is, sealed.
const maxObject = 64 << 10

var (
	// ErrGone says that no object of the note is in the store.
	ErrGone = errors.New("note: there is no such object")
	// ErrDiffers says that an object is not a note that Put wrote under this id.
	ErrDiffers = errors.New("note: the object is not the note that was written")
)

// Opener opens what a Sealer sealed. *sealer.Sealer is one.
type Opener interface {
	Open(ctx context.Context, key, sealed, aad string) ([]byte, error)
}

// Reader reads notes.
type Reader struct {
	Objects interface {
		Get(ctx context.Context, key string) (io.ReadCloser, error)
	}
	Opener Opener
	Tenant string
}

// Read is a note as its object says it. Said is computed from it, for the caller to hold against the entry.
type Read struct {
	Note
	Author, Text string
	At           time.Time
}

// Read opens a note. The errors hold neither the text nor the salt.
func (r *Reader) Read(ctx context.Context, id string) (Read, error) {
	body, err := r.Objects.Get(ctx, key(id))
	if errs.Is(err, "not_found") {
		return Read{}, ErrGone
	}
	if err != nil {
		return Read{}, err
	}
	defer func() { _ = body.Close() }()
	sealed, err := io.ReadAll(io.LimitReader(body, maxObject+1))
	if err != nil {
		return Read{}, errs.New("store_unavailable", map[string]any{"store": "object"})
	}
	if len(sealed) > maxObject {
		return Read{}, ErrDiffers
	}
	plain, err := r.Opener.Open(ctx, sealKey, string(sealed), (&Notes{Tenant: r.Tenant}).place(id))
	if errs.Is(err, "key_service_unavailable") || ctx.Err() != nil {
		return Read{}, errs.New("key_service_unavailable")
	}
	if err != nil {
		return Read{}, ErrDiffers
	}
	v, err := record.Parse(plain, record.MaxRecord)
	if err != nil {
		return Read{}, ErrDiffers
	}
	text := func(name string) string { t, _ := v.Get(name).Text(); return t }
	at, _ := v.Get("at").Whole()
	salt, err := base64.StdEncoding.DecodeString(text("salt"))
	if err != nil || len(salt) != saltSize || text("id") != id {
		return Read{}, ErrDiffers
	}
	said, err := saidOf(text("salt"), text("text"))
	if err != nil {
		return Read{}, ErrDiffers
	}
	return Read{Note: Note{ID: id, Said: said}, Author: text("author"), Text: text("text"), At: time.UnixMicro(at).UTC()}, nil
}

// Folder is where the objects of the notes lie.
const Folder = "note/"

// IDOf gives the id of the note that an object in Folder is, or "".
func IDOf(object string) string {
	id, ok := strings.CutSuffix(strings.TrimPrefix(object, Folder), ".note")
	if !ok || key(id) != object {
		return ""
	}
	return id
}

// Key names the object of a note.
func Key(id string) string { return key(id) }
