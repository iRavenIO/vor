package segment

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/iRavenIO/aviary/go/record"
)

// Fork is the area of the evidence of forks: what a sender sent, under a seal, for a place that is held with another hash.
// It is never a part of a stream.
const Fork Area = "fork"

var forkForm = regexp.MustCompile(`^[0-9]{12}-[0-9a-f]{16}\.seg$`)

// ForkName is the name of the evidence of a fork at a place of a stream. It says the place and the hash that the sender
// has for it, so the same fork seen twice is one object.
func ForkName(s Stream, seq int64, seen record.Hash) string {
	return fmt.Sprintf("%s/%s%012d-%s.seg", Fork, s.folder(), seq, hex.EncodeToString(seen[:8]))
}

// WriteFork keeps the evidence of a fork at seq, encrypted with the key of the stream for the month of at. When the object
// is there already, from an earlier sight of the same fork, it stays as it is, and it must open.
func (k *Store) WriteFork(ctx context.Context, s Stream, at time.Time, seq int64, seen record.Hash, c Content) (string, error) {
	if err := k.check(s); err != nil {
		return "", err
	}
	if at.IsZero() || seq < 1 || seq > lastNumber || seen.IsZero() {
		return "", fmt.Errorf("%w: not the place of a fork", ErrRefused)
	}
	clearForm, err := plain(s, c)
	if err != nil {
		return "", err
	}
	keyName := KeyName(s, at)
	key, err := k.makeKey(ctx, s, keyName)
	if err != nil {
		return "", err
	}
	object := ForkName(s, seq, seen)
	data := encrypt(key, k.place(object, keyName), clearForm)
	_, putErr := k.o.Sealed.PutIfAbsent(ctx, object, bytes.NewReader(data), int64(len(data)))
	// The answer to the write can be lost. What stands in the store decides.
	back, err := get(ctx, k.o.Sealed, object, len(data))
	if err == nil && bytes.Equal(back, data) {
		return object, nil
	}
	if putErr != nil {
		return "", unavailable(putErr)
	}
	if _, err := k.ReadFork(ctx, s, object); err != nil {
		return "", err
	}
	return object, nil
}

// ReadFork opens the evidence of a fork. Its entry names no key, so the key is that of the month in which the store took the
// object, or of a month beside it.
func (k *Store) ReadFork(ctx context.Context, s Stream, object string) (Content, error) {
	if err := k.check(s); err != nil {
		return Content{}, err
	}
	name, ok := strings.CutPrefix(object, string(Fork)+"/"+s.folder())
	if !ok || !forkForm.MatchString(name) {
		return Content{}, fmt.Errorf("%w: the name is not that of a fork of the stream", ErrDamaged)
	}
	page, err := k.o.Sealed.List(ctx, object, "")
	if err != nil {
		return Content{}, unavailable(err)
	}
	at := k.o.Clock.Now()
	for _, o := range page {
		if o.Key == object && !o.Modified.IsZero() {
			at = o.Modified
		}
	}
	var first error
	for _, month := range []int{0, -1, 1} {
		c, err := k.open(ctx, k.o.Sealed, s, object, KeyName(s, time.Date(at.UTC().Year(), at.UTC().Month()+time.Month(month), 1, 0, 0, 0, 0, time.UTC)))
		if err == nil || errors.Is(err, ErrMissing) || errors.Is(err, ErrUnavailable) {
			return c, err
		}
		if first == nil {
			first = err
		}
	}
	return Content{}, first
}
