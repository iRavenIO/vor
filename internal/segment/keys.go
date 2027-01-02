package segment

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/sealer"
)

const (
	// sealKey is the key of the key service that wraps the data keys.
	sealKey = "odin-vor-streams"

	// holdFor is how long an opened data key stays in memory.
	holdFor = 60 * time.Second

	maxKeyObject = 4 << 10
)

// ErrKeyGone says that the data key is not in the store. The stream was deleted, and nobody can read the segment.
var ErrKeyGone = errors.New("segment: the key of the stream is gone")

var keyForm = regexp.MustCompile(`^[0-9]{4}(0[1-9]|1[0-2])\.key$`)

// KeyName is the object of the data key for the records of a stream that are received in the month of at.
func KeyName(s Stream, at time.Time) string {
	return "key/" + s.folder() + at.UTC().Format("200601") + ".key"
}

// opened is a data key in memory.
type opened struct {
	aead  cipher.AEAD
	until time.Time
}

// bound is what the data key of that name belongs to: the owner of the stream, and the full path of the key object, which
// names the ledger, the purpose, the stream and the month. It opens for nothing else.
func (k *Store) bound(s Stream, name string) string {
	return "vor_stream_key/" + s.Owner + "/" + k.path(name)
}

// ofStream tells whether the name is that of a key of the stream.
func (s Stream) ofStream(name string) bool {
	month, ok := strings.CutPrefix(name, "key/"+s.folder())
	return ok && keyForm.MatchString(month)
}

// held gives a key from memory, and forgets every key whose time is over.
func (k *Store) held(name string) (cipher.AEAD, int, bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	now := k.o.Clock.Now()
	for n, o := range k.keys {
		if !now.Before(o.until) {
			delete(k.keys, n)
		}
	}
	o, ok := k.keys[name]
	if !ok {
		return nil, k.drops, false
	}
	return o.aead, k.drops, true
}

// hold keeps a key in memory, unless a key was dropped while this one was being opened.
func (k *Store) hold(name string, aead cipher.AEAD, drops int) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if drops != k.drops {
		return
	}
	o := &opened{aead: aead, until: k.o.Clock.Now().Add(holdFor)}
	k.keys[name] = o
	// A store that nobody asks again must forget it too.
	time.AfterFunc(holdFor, func() {
		k.mu.Lock()
		defer k.mu.Unlock()
		if k.keys[name] == o {
			delete(k.keys, name)
		}
	})
}

// Drop forgets the data keys of a stream at once.
func (k *Store) Drop(s Stream) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.drops++
	for name := range k.keys {
		if strings.Contains(name, " key/"+s.folder()) {
			delete(k.keys, name)
		}
	}
}

// key opens a data key that is there. The bound text has the owner in it, so a key in memory is for that owner only.
func (k *Store) key(ctx context.Context, s Stream, name string) (cipher.AEAD, error) {
	if !s.ofStream(name) {
		return nil, fmt.Errorf("%w: the key is not one of the stream", ErrDamaged)
	}
	memory := s.Owner + " " + name
	aead, drops, ok := k.held(memory)
	if ok {
		return aead, nil
	}
	wrapped, err := get(ctx, k.o.Sealed, name, maxKeyObject)
	if errors.Is(err, errLarge) {
		return nil, fmt.Errorf("%w: the object is no data key", ErrDamaged)
	}
	if errs.Is(err, "not_found") {
		return nil, ErrKeyGone
	}
	if err != nil {
		return nil, err
	}
	raw, err := k.o.Sealer.Open(ctx, sealKey, string(wrapped), k.bound(s, name))
	if errors.Is(err, sealer.ErrOpen) {
		return nil, fmt.Errorf("%w: the data key was changed or moved, or belongs to another owner", ErrDamaged)
	}
	if err != nil {
		return nil, unavailable(err)
	}
	defer clear(raw)
	if aead, err = newAEAD(raw); err != nil {
		return nil, err
	}
	k.hold(memory, aead, drops)
	return aead, nil
}

// makeKey opens the data key, and makes it first when it is not there. Of several that make it at once, the key that is
// in the store is the one that all of them use.
func (k *Store) makeKey(ctx context.Context, s Stream, name string) (cipher.AEAD, error) {
	aead, err := k.key(ctx, s, name)
	if !errors.Is(err, ErrKeyGone) {
		return aead, err
	}
	raw := make([]byte, 32)
	_, _ = rand.Read(raw) // never fails
	wrapped, err := k.o.Sealer.Seal(ctx, sealKey, raw, k.bound(s, name))
	clear(raw)
	if err != nil {
		return nil, unavailable(err)
	}
	_, putErr := k.o.Sealed.PutIfAbsent(ctx, name, bytes.NewReader([]byte(wrapped)), int64(len(wrapped)))
	aead, err = k.key(ctx, s, name)
	if putErr != nil && errors.Is(err, ErrKeyGone) {
		return nil, unavailable(putErr)
	}
	return aead, err
}

func newAEAD(raw []byte) (cipher.AEAD, error) {
	if len(raw) != 32 {
		return nil, fmt.Errorf("%w: the data key has another length", ErrDamaged)
	}
	block, err := aes.NewCipher(raw)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

// Keys lists the data keys of a stream that are in the store, in the order of their months.
func (k *Store) Keys(ctx context.Context, s Stream) ([]string, error) {
	if err := k.check(s); err != nil {
		return nil, err
	}
	var out []string
	err := all(ctx, k.o.Sealed, "key/"+s.folder(), func(o blob.Object) {
		if s.ofStream(o.Key) {
			out = append(out, o.Key)
		}
	})
	return out, err
}

// remover is a store that can destroy an object. *blob.Store is one.
type remover interface {
	Delete(ctx context.Context, key string) error
}

// RemoveKeys destroys these data keys of a stream and forgets them. It tells whether the store holds none of them any
// more: only a read says so, because a removal that was answered can have been lost. Nobody can read a segment again
// whose key is gone. A key that was opened in another copy is forgotten there within a minute.
func (k *Store) RemoveKeys(ctx context.Context, s Stream, names []string) (bool, error) {
	if err := k.check(s); err != nil {
		return false, err
	}
	store, ok := k.o.Sealed.(remover)
	if !ok {
		return false, fmt.Errorf("%w: this store destroys no key", ErrRefused)
	}
	for _, name := range names {
		if !s.ofStream(name) {
			return false, fmt.Errorf("%w: the key is not one of the stream", ErrRefused)
		}
	}
	k.Drop(s)
	var first error
	for _, name := range names {
		if err := store.Delete(ctx, name); err != nil && first == nil {
			first = unavailable(err)
		}
	}
	k.Drop(s)
	if first != nil {
		return false, first
	}
	for _, name := range names {
		body, err := k.o.Sealed.Get(ctx, name)
		if err == nil {
			_ = body.Close()
			return false, nil
		}
		if !errs.Is(err, "not_found") {
			return false, unavailable(err)
		}
	}
	return true, nil
}
