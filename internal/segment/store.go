package segment

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/errs"
)

var (
	// ErrMissing says that there is no object of that name.
	ErrMissing = errors.New("segment: the object is not there")
	// ErrUnavailable says that a store or the key service did not answer.
	ErrUnavailable = errors.New("segment: a store is not available")
)

func unavailable(err error) error { return fmt.Errorf("%w: %w", ErrUnavailable, err) }

// draws is how many random names are tried. One that is taken is as good as impossible.
const draws = 3

// Objects is the part of the object store that segments need. *blob.Store is one.
type Objects interface {
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	PutIfAbsent(ctx context.Context, key string, r io.Reader, size int64) (bool, error)
}

// Sealer wraps and opens the data keys. *sealer.Sealer is one.
type Sealer interface {
	Seal(ctx context.Context, key string, plain []byte, aad string) (string, error)
	Open(ctx context.Context, key, sealed, aad string) ([]byte, error)
}

// Options are what a store of segments is made of.
type Options struct {
	// Sealed holds the segments that a seal covers and the data keys, and Working the segments that wait. Both can be one
	// bucket. Neither may keep old versions of an object: a key that is destroyed would stay in one.
	Sealed, Working Objects
	Sealer          Sealer
	Clock           clock.Clock
	// Root is the path of Vör in the bucket, "<tenant>/vor/". It is bound into every segment.
	Root string
}

// Store writes and reads segments.
type Store struct {
	o Options

	mu    sync.Mutex
	keys  map[string]*opened
	drops int
}

func (k *Store) area(a Area) (Objects, bool) {
	switch a {
	case Held:
		return k.o.Sealed, true
	case Waiting:
		return k.o.Working, true
	}
	return nil, false
}

// New makes a store of segments.
func New(o Options) *Store { return &Store{o: o, keys: map[string]*opened{}} }

// Written is a segment that was written and read back.
type Written struct {
	// Object is its name, without the root.
	Object string
	// ObjectHash is the SHA-384 of the stored bytes, and PlainHash that of the bytes before the encryption.
	ObjectHash, PlainHash string
	// Key is the name of the object of its data key.
	Key string
}

// Write encrypts a segment under the stream's key for the month of at, writes it under a name that nobody had, and reads
// it back.
func (k *Store) Write(ctx context.Context, area Area, s Stream, at time.Time, c Content) (Written, error) {
	objects, ok := k.area(area)
	if !ok {
		return Written{}, fmt.Errorf("%w: the area is not known", ErrRefused)
	}
	if err := s.check(); err != nil {
		return Written{}, err
	}
	if at.IsZero() {
		return Written{}, fmt.Errorf("%w: the time of receipt is missing", ErrRefused)
	}
	clearForm, err := plain(s, c)
	if err != nil {
		return Written{}, err
	}
	w := Written{PlainHash: digest(clearForm), Key: KeyName(s, at)}
	key, err := k.makeKey(ctx, s, w.Key)
	if err != nil {
		return Written{}, err
	}
	for range draws {
		w.Object = fmt.Sprintf("%s/%s%012d-%012d-%s.seg", area, s.folder(), c.First, c.Last, random())
		data := encrypt(key, k.o.Root+w.Object, clearForm)
		_, putErr := objects.PutIfAbsent(ctx, w.Object, bytes.NewReader(data), int64(len(data)))
		// The answer to the write can be lost, or be that of a second try. What stands in the store decides.
		back, err := get(ctx, objects, w.Object, len(data))
		switch {
		case err == nil && bytes.Equal(back, data):
			w.ObjectHash = digest(data)
			return w, nil
		case putErr != nil:
			return Written{}, unavailable(putErr)
		case errs.Is(err, "not_found"):
			return Written{}, unavailable(err)
		case err != nil && !errors.Is(err, errLarge):
			return Written{}, err
		}
	}
	return Written{}, unavailable(errors.New("every name that was drawn holds something else"))
}

// Read opens a segment with the key that its entry names.
func (k *Store) Read(ctx context.Context, s Stream, object, keyName string) (Content, error) {
	if err := s.check(); err != nil {
		return Content{}, err
	}
	area, first, last, err := numbersOf(s, object)
	if err != nil {
		return Content{}, err
	}
	objects, ok := k.area(area)
	if !ok {
		return Content{}, fmt.Errorf("%w: the area is not known", ErrDamaged)
	}
	key, err := k.key(ctx, s, keyName)
	if err != nil {
		return Content{}, err
	}
	data, err := get(ctx, objects, object, maxSize+len(magic)+nonceSize+key.Overhead())
	if errs.Is(err, "not_found") {
		return Content{}, ErrMissing
	}
	if errors.Is(err, errLarge) {
		return Content{}, fmt.Errorf("%w: it is too large", ErrDamaged)
	}
	if err != nil {
		return Content{}, err
	}
	clearForm, err := decrypt(key, k.o.Root+object, data)
	if err != nil {
		return Content{}, err
	}
	c, err := read(s, clearForm)
	if err != nil {
		return Content{}, err
	}
	if c.First != first || c.Last != last {
		return Content{}, fmt.Errorf("%w: its numbers are not those of its name", ErrDamaged)
	}
	return c, nil
}

var nameForm = regexp.MustCompile(`^([0-9]{12})-([0-9]{12})-[0-9a-f]{16}\.seg$`)

// numbersOf reads the name of a segment of the stream.
func numbersOf(s Stream, object string) (area Area, first, last int64, err error) {
	where, rest, _ := strings.Cut(object, "/")
	name, ok := strings.CutPrefix(rest, s.folder())
	parts := nameForm.FindStringSubmatch(name)
	if !ok || parts == nil {
		return "", 0, 0, fmt.Errorf("%w: the name is not one of the stream", ErrDamaged)
	}
	number := func(digits string) (n int64) {
		for _, d := range []byte(digits) {
			n = n*10 + int64(d-'0')
		}
		return n
	}
	return Area(where), number(parts[1]), number(parts[2]), nil
}

var errLarge = errors.New("segment: an object is larger than it may be")

func get(ctx context.Context, objects Objects, key string, most int) ([]byte, error) {
	body, err := objects.Get(ctx, key)
	if err != nil {
		return nil, unavailable(err)
	}
	defer func() { _ = body.Close() }()
	data, err := io.ReadAll(io.LimitReader(body, int64(most)+1))
	if err != nil {
		return nil, unavailable(err)
	}
	if len(data) > most {
		return nil, errLarge
	}
	return data, nil
}

// digest is the plain SHA-384, which an ordinary tool gives for the object too.
func digest(data []byte) string { return "sha384:" + record.DigestOf(data).SHA384 }

func random() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b) // never fails
	return hex.EncodeToString(b)
}
