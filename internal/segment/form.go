// Package segment keeps the records and seals of one batch in the object store: encrypted, written once, and exactly as
// they came. Each stream has a data key for each month. When its key objects are gone, nobody can read the stream again;
// that is how Vör deletes.
package segment

import (
	"bytes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/ids"
)

const (
	// The form of a segment before it is encrypted: a header with this schema, the records, the seals, one to a line.
	family = "vor-segment/v"
	schema = family + "1"
	// Form is the number of the form of a segment in forms.txt. The schema ends with it. KeyForm is that of the object
	// of a data key.
	Form    = 1
	KeyForm = 1
	// magic begins the encrypted form. The nonce and the sealed bytes follow it.
	magic = "VOR1"

	nonceSize = 12
	tagSize   = 16
	// maxSize is the largest segment. A batch has at most 32 MiB.
	maxSize = 48 << 20

	// maxHeader is the longest header. It has ids, numbers and hashes only.
	maxHeader = 4 << 10

	lastNumber = 999_999_999_999
)

// Area is the part of the store that a segment lies in.
type Area string

const (
	// Held is for records that a seal covers.
	Held Area = "seg"
	// Waiting is for records that wait for a seal.
	Waiting Area = "wait"
)

// Stream is one chain of a sender.
type Stream struct {
	// Owner is the reference of the sender's owner. The data keys of the stream are bound to it.
	Owner string
	// Device is the id of the sender.
	Device string
	// ID is the id of a run, or "install" for the installation log.
	ID string
}

// Installation is the stream of the installation log.
const Installation = "install"

var (
	deviceForm = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
)

// check keeps anything out of a path that is not an id.
func (s Stream) check() error {
	if !deviceForm.MatchString(s.Device) || !ids.Valid(s.Owner, "vp") || (s.ID != Installation && !record.IsRunID(s.ID)) {
		return fmt.Errorf("%w: a part of the stream's name is no id", ErrRefused)
	}
	return nil
}

func (s Stream) folder() string { return s.Device + "/" + s.ID + "/" }

// Content is what a segment holds.
type Content struct {
	RecordSchema string
	// First and Last are the sequence numbers of the records.
	First, Last int64
	// Prev is the hash of the record before First, and Head that of Last.
	Prev, Head record.Hash
	// Records has one line for each number from First to Last, and Seals any number. No line has its line feed.
	Records, Seals [][]byte
}

var (
	// ErrRefused says that something cannot be a segment.
	ErrRefused = errors.New("segment: this cannot be a segment")
	// ErrDamaged says that an object does not open: it was changed, moved, or belongs to another stream.
	ErrDamaged = errors.New("segment: an object does not open")
	// ErrNewer says that a segment opens and has a later form than this program knows.
	ErrNewer = errors.New("segment: it was made by a newer version")
)

func line(b []byte) bool { return len(b) > 0 && !bytes.ContainsRune(b, '\n') }

func (c Content) check() error {
	bad := func(b []byte) bool { return !line(b) }
	if c.First < 0 || c.Last < c.First || c.Last > lastNumber || int64(len(c.Records)) != c.Last-c.First+1 || c.RecordSchema == "" ||
		slices.ContainsFunc(c.Records, bad) || slices.ContainsFunc(c.Seals, bad) {
		return fmt.Errorf("%w: its lines are not those that its numbers name", ErrRefused)
	}
	return nil
}

// plain is the form before the encryption.
func plain(s Stream, c Content) ([]byte, error) {
	if err := c.check(); err != nil {
		return nil, err
	}
	header, err := record.ObjectValue(
		record.Field("schema", record.TextValue(schema)),
		record.Field("device_id", record.TextValue(s.Device)),
		record.Field("stream", record.TextValue(s.ID)),
		record.Field("record_schema", record.TextValue(c.RecordSchema)),
		record.Field("first", record.WholeValue(c.First)),
		record.Field("last", record.WholeValue(c.Last)),
		record.Field("prev", record.TextValue(c.Prev.String())),
		record.Field("head", record.TextValue(c.Head.String())),
	).Canonical()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrRefused, err)
	}
	if len(header) > maxHeader {
		return nil, fmt.Errorf("%w: its header is too long", ErrRefused)
	}
	size := len(header) + 1
	for _, lines := range [][][]byte{c.Records, c.Seals} {
		for _, l := range lines {
			size += len(l) + 1
		}
	}
	if size > maxSize {
		return nil, fmt.Errorf("%w: it is too large", ErrRefused)
	}
	out := make([]byte, 0, size)
	out = append(append(out, header...), '\n')
	for _, lines := range [][][]byte{c.Records, c.Seals} {
		for _, l := range lines {
			out = append(append(out, l...), '\n')
		}
	}
	return out, nil
}

// read takes exactly what plain writes for that stream.
func read(s Stream, data []byte) (Content, error) {
	damaged := func(why string) (Content, error) { return Content{}, fmt.Errorf("%w: %s", ErrDamaged, why) }
	header, rest, ok := bytes.Cut(data, []byte{'\n'})
	if !ok || (len(rest) > 0 && rest[len(rest)-1] != '\n') {
		return damaged("a line is not whole")
	}
	v, err := record.Parse(header, maxHeader)
	if err != nil {
		return damaged("the header is not JSON")
	}
	name, _ := v.Get("schema").Text()
	if newer(name) {
		return Content{}, ErrNewer
	}
	var c Content
	var okay [6]bool
	c.RecordSchema, okay[0] = v.Get("record_schema").Text()
	c.First, okay[1] = v.Get("first").Whole()
	c.Last, okay[2] = v.Get("last").Whole()
	prev, _ := v.Get("prev").Text()
	c.Prev, okay[3] = record.ParseHash(prev)
	head, _ := v.Get("head").Text()
	c.Head, okay[4] = record.ParseHash(head)
	device, _ := v.Get("device_id").Text()
	stream, _ := v.Get("stream").Text()
	okay[5] = name == schema && device == s.Device && stream == s.ID
	if slices.Contains(okay[:], false) {
		return damaged("the header is not that of the stream")
	}
	var lines [][]byte
	if len(rest) > 0 {
		lines = bytes.Split(rest[:len(rest)-1], []byte{'\n'})
	}
	count := c.Last - c.First + 1
	if count < 1 || count > int64(len(lines)) {
		return damaged("records are missing")
	}
	c.Records, c.Seals = lines[:count:count], lines[count:]
	// The same content must give the same bytes: nothing may be in a segment that its reader does not tell.
	again, err := plain(s, c)
	if err != nil || !bytes.Equal(again, data) {
		return damaged("it is not in the form of a segment")
	}
	return c, nil
}

// newer is true for the name of a later form.
func newer(name string) bool {
	digits, ok := strings.CutPrefix(name, family)
	n, err := strconv.ParseUint(digits, 10, 32)
	return ok && err == nil && n > 1 && strconv.FormatUint(n, 10) == digits
}

// encrypt seals the plain form for one place.
func encrypt(key cipher.AEAD, place string, data []byte) []byte {
	out := make([]byte, len(magic)+nonceSize, len(magic)+nonceSize+len(data)+key.Overhead())
	copy(out, magic)
	nonce := out[len(magic):]
	_, _ = rand.Read(nonce) // never fails
	return key.Seal(out, nonce, data, []byte(place))
}

func decrypt(key cipher.AEAD, place string, data []byte) ([]byte, error) {
	if len(data) < len(magic)+nonceSize || string(data[:len(magic)]) != magic {
		return nil, fmt.Errorf("%w: it does not begin like a segment", ErrDamaged)
	}
	nonce := data[len(magic) : len(magic)+nonceSize]
	out, err := key.Open(nil, nonce, data[len(magic)+nonceSize:], []byte(place))
	if err != nil {
		return nil, fmt.Errorf("%w: it was changed or moved, or another key made it", ErrDamaged)
	}
	return out, nil
}
