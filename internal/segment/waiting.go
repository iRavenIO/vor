package segment

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/iRavenIO/odin/pkg/blob"
)

// Shelf is the part of the object store that waiting segments need: they are found by a listing, and they are removed.
// *blob.Store is one.
type Shelf interface {
	Listed
	Delete(ctx context.Context, key string) error
}

// Listed is a store that can also say what it holds, in the order of the names. *blob.Store is one.
type Listed interface {
	Objects
	List(ctx context.Context, prefix, after string) ([]blob.Object, error)
}

// Beyond tells whether the store holds a segment of the stream that a seal covers and that begins above seq. It asks the
// store once. The names of the segments of a stream stand in the order of their first record.
func (k *Store) Beyond(ctx context.Context, s Stream, seq int64) (bool, error) {
	if !deviceForm.MatchString(s.Device) || seq < 0 {
		return false, fmt.Errorf("%w: not the place of a stream", ErrRefused)
	}
	prefix := string(Held) + "/" + s.folder()
	// "~" stands behind every letter of a name, so this is behind each segment that begins at seq or below.
	page, err := k.o.Sealed.List(ctx, prefix, fmt.Sprintf("%s%012d-~", prefix, seq))
	if err != nil {
		return false, unavailable(err)
	}
	return len(page) > 0, nil
}

// Waited is a waiting segment as a listing shows it. Nothing of it was opened.
type Waited struct {
	// Object is its name, without the root.
	Object      string
	First, Last int64
	// Size is that of the stored object, and Modified when the store took it.
	Size     int64
	Modified time.Time
}

var waitingRoot = string(Waiting) + "/"

// all lists every object under a prefix, page by page.
func all(ctx context.Context, shelf Listed, prefix string, each func(blob.Object)) error {
	after := ""
	for {
		page, err := shelf.List(ctx, prefix, after)
		if err != nil {
			return unavailable(err)
		}
		for _, o := range page {
			each(o)
		}
		if len(page) == 0 || page[len(page)-1].Key <= after {
			return nil
		}
		after = page[len(page)-1].Key
	}
}

// Waiting lists the waiting segments of a sender by the id of the stream. An object whose name is not that of a segment
// is left out: nothing that Vör writes has such a name.
func (k *Store) Waiting(ctx context.Context, device string) (map[string][]Waited, error) {
	if !deviceForm.MatchString(device) {
		return nil, fmt.Errorf("%w: the sender's name is no id", ErrRefused)
	}
	out := map[string][]Waited{}
	err := all(ctx, k.o.Working, waitingRoot+device+"/", func(o blob.Object) {
		stream, _, ok := strings.Cut(strings.TrimPrefix(o.Key, waitingRoot+device+"/"), "/")
		if !ok {
			return
		}
		_, first, last, err := numbersOf(Stream{Device: device, ID: stream}, o.Key)
		if err != nil || first < 1 || last < first {
			return
		}
		out[stream] = append(out[stream], Waited{Object: o.Key, First: first, Last: last, Size: o.Size, Modified: o.Modified})
	})
	return out, err
}

// ReadWaiting opens a waiting segment. No entry names its key, so the key is that of the month in which the store took the
// object, or of a month beside it: the clocks of Vör and of the store can stand on two sides of the end of a month.
func (k *Store) ReadWaiting(ctx context.Context, s Stream, w Waited) (Content, error) {
	if !strings.HasPrefix(w.Object, waitingRoot) {
		return Content{}, fmt.Errorf("%w: the object does not wait", ErrRefused)
	}
	at := w.Modified
	if at.IsZero() {
		at = k.o.Clock.Now()
	}
	var first error
	for _, month := range []int{0, -1, 1} {
		c, err := k.Read(ctx, s, w.Object, KeyName(s, time.Date(at.UTC().Year(), at.UTC().Month()+time.Month(month), 1, 0, 0, 0, 0, time.UTC)))
		if err == nil || errors.Is(err, ErrMissing) || errors.Is(err, ErrUnavailable) {
			return c, err
		}
		if first == nil {
			first = err
		}
	}
	return Content{}, first
}

// Remove removes a waiting segment. It removes nothing else: a segment that an entry names is never removed here.
func (k *Store) Remove(ctx context.Context, object string) error {
	rest, ok := strings.CutPrefix(object, waitingRoot)
	if !ok || strings.Contains(rest, "..") || !strings.HasSuffix(rest, ".seg") {
		return fmt.Errorf("%w: only a waiting segment is removed", ErrRefused)
	}
	if err := k.o.Working.Delete(ctx, object); err != nil {
		return unavailable(err)
	}
	return nil
}

// RemoveOld removes every waiting segment that the store took before that time, and tells how many. A waiting record has
// no receipt, so its sender still holds it.
func (k *Store) RemoveOld(ctx context.Context, before time.Time) (int, error) {
	var old []string
	err := all(ctx, k.o.Working, waitingRoot, func(o blob.Object) {
		if !o.Modified.IsZero() && o.Modified.Before(before) {
			old = append(old, o.Key)
		}
	})
	if err != nil {
		return 0, err
	}
	n := 0
	for _, object := range old {
		if err := k.Remove(ctx, object); err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}

// RemoveStream removes every waiting segment of a stream.
func (k *Store) RemoveStream(ctx context.Context, s Stream) error {
	if err := k.check(s); err != nil {
		return err
	}
	var objects []string
	if err := all(ctx, k.o.Working, waitingRoot+s.folder(), func(o blob.Object) { objects = append(objects, o.Key) }); err != nil {
		return err
	}
	for _, object := range objects {
		if err := k.Remove(ctx, object); err != nil {
			return err
		}
	}
	return nil
}
