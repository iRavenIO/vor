package send

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/iRavenIO/aviary/go/record"
)

// ErrDamaged says that the log in the folder is not the one that was written. Nothing is repaired: a person has to look.
var ErrDamaged = errors.New("send: the log in the folder is damaged")

const (
	// partBytes is the size at which the next part of the log begins.
	partBytes = 4 << 20
	// perStream is how many records a stream gets before the next stream begins, so that Vör can check each as a whole.
	perStream = 50_000
)

// place is a record by its stream, its number and its hash. Number 0 is the place before the first record of a stream.
type place struct {
	Stream string
	Seq    int64
	Hash   record.Hash
}

// part is one file of the log: records of one stream in their order, each on a line.
type part struct {
	stream string
	first  int64
	// ends holds where each record ends in the file. It is nil until the part was read.
	ends []int64
	// last is the newest record. It is known when the part was read.
	last place
}

func (p *part) read() bool { return p.ends != nil }

func (p *part) size() int64 {
	if len(p.ends) == 0 {
		return 0
	}
	return p.ends[len(p.ends)-1]
}

// disk is the log in a folder. Its owner holds a lock around every call.
type disk struct {
	dir    string
	device string
	parts  []*part
	head   place
	// broken is why nothing can be written any more: after a failed write nobody knows what the disk holds.
	broken error
	open   *os.File
}

var partName = regexp.MustCompile(`^(run_[0-9A-Z]{26})-([0-9]{12})\.log$`)

func (d *disk) path(p *part) string {
	return filepath.Join(d.dir, fmt.Sprintf("%s-%012d.log", p.stream, p.first))
}

// openDisk reads which parts there are, and the newest one whole. What a fall of the machine left of a record that was
// never written to its end is taken away: no Append said that it was there.
func openDisk(dir, device string) (*disk, error) {
	d := &disk{dir: dir, device: device}
	files, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	// The names sort by stream and number, and a later stream has a later name.
	for _, f := range files {
		m := partName.FindStringSubmatch(f.Name())
		if m == nil {
			continue
		}
		first, err := strconv.ParseInt(m[2], 10, 64)
		if err != nil || first < 1 || !record.IsRunID(m[1]) {
			return nil, fmt.Errorf("%w: the name %s", ErrDamaged, f.Name())
		}
		d.parts = append(d.parts, &part{stream: m[1], first: first})
	}
	for len(d.parts) > 0 {
		p := d.parts[len(d.parts)-1]
		if err := d.load(p, true); err != nil {
			return nil, err
		}
		if len(p.ends) > 0 {
			d.head = p.last
			break
		}
		if err := os.Remove(d.path(p)); err != nil {
			return nil, err
		}
		d.parts = d.parts[:len(d.parts)-1]
	}
	return d, nil
}

// load reads a part and holds each record against the one before it.
func (d *disk) load(p *part, newest bool) error {
	f, err := os.OpenFile(d.path(p), os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	lines := bufio.NewReaderSize(f, 64<<10)
	ends, at, before := []int64{}, int64(0), ""
	last := place{Stream: p.stream, Seq: p.first - 1}
	for {
		line, err := lines.ReadBytes('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if err != nil {
			if len(line) == 0 {
				break
			}
			if !newest {
				return fmt.Errorf("%w: %s ends within a record", ErrDamaged, filepath.Base(f.Name()))
			}
			if err := f.Truncate(at); err != nil {
				return err
			}
			if err := f.Sync(); err != nil {
				return err
			}
			break
		}
		if at == 0 && p.first > 1 {
			before = linkOf(line)
		}
		hash, err := record.Envelope{Schema: record.SchemaService, Sender: d.device, Stream: p.stream, Sequence: last.Seq + 1, Prev: before}.
			Check(bytes.TrimSuffix(line, []byte{'\n'}), nil)
		if err != nil {
			return fmt.Errorf("%w: record %d of %s", ErrDamaged, last.Seq+1, p.stream)
		}
		at += int64(len(line))
		ends, before = append(ends, at), hash.String()
		last.Seq, last.Hash = last.Seq+1, hash
	}
	p.ends, p.last = ends, last
	return nil
}

func linkOf(line []byte) string {
	r, err := record.Read(bytes.TrimSuffix(line, []byte{'\n'}))
	if err != nil {
		return ""
	}
	text, _ := r.Get("prev_hash").Text()
	return text
}

// add writes records behind the head. They are on the disk when it returns without an error.
func (d *disk) add(stream string, lines [][]byte, last place) error {
	if d.broken != nil {
		return d.broken
	}
	var p *part
	if n := len(d.parts); n > 0 {
		p = d.parts[n-1]
	}
	begins := p == nil || p.stream != stream || p.size() >= partBytes
	if begins {
		if d.open != nil {
			_ = d.open.Close()
			d.open = nil
		}
		p = &part{stream: stream, first: last.Seq - int64(len(lines)) + 1, ends: []int64{}}
	}
	if d.open == nil {
		mode := os.O_WRONLY
		if begins {
			mode |= os.O_CREATE | os.O_EXCL
		}
		f, err := os.OpenFile(d.path(p), mode, 0o600)
		if err != nil {
			return err
		}
		d.open = f
	}
	var all bytes.Buffer
	ends := p.ends
	for _, line := range lines {
		all.Write(line)
		all.WriteByte('\n')
		ends = append(ends, p.size()+int64(all.Len()))
	}
	_, err := d.open.WriteAt(all.Bytes(), p.size())
	if err != nil && d.undo(p, begins) == nil {
		// A full disk, for example. Nothing of these records is there, and the next ones may fit again.
		return err
	}
	if err == nil {
		err = d.open.Sync()
	}
	if err == nil && begins {
		err = syncDir(d.dir)
	}
	if err != nil {
		d.broken = fmt.Errorf("send: the log cannot be written, open the folder again: %w", err)
		return d.broken
	}
	if begins {
		d.parts = append(d.parts, p)
	}
	p.ends, p.last, d.head = ends, last, last
	return nil
}

// undo takes away what a failed write left.
func (d *disk) undo(p *part, begins bool) error {
	if begins {
		_ = d.open.Close()
		d.open = nil
		return os.Remove(d.path(p))
	}
	if err := d.open.Truncate(p.size()); err != nil {
		return err
	}
	return d.open.Sync()
}

// after gives the records behind a place, of one stream, and the place of the last one. It gives none when there is none.
// When the place is the end of a stream, they are of the next one.
func (d *disk) after(from place, most int, bytesMost int64) (stream string, lines [][]byte, last place, err error) {
	i := slices.IndexFunc(d.parts, func(p *part) bool { return p.stream > from.Stream || p.stream == from.Stream && p.first > from.Seq })
	switch {
	case i < 0:
		i = len(d.parts) - 1
	case i > 0 && d.parts[i-1].stream == from.Stream:
		i--
	}
	for ; i >= 0 && i < len(d.parts); i++ {
		p := d.parts[i]
		if !p.read() {
			if err := d.load(p, false); err != nil {
				return "", nil, last, err
			}
		}
		if p.stream < from.Stream || p.stream == from.Stream && p.last.Seq <= from.Seq {
			continue
		}
		if p.stream != from.Stream {
			from = place{Stream: p.stream}
		}
		if p.first > from.Seq+1 {
			return "", nil, last, fmt.Errorf("%w: %s has no record %d", ErrDamaged, p.stream, from.Seq+1)
		}
		lines, last, err = d.cut(p, from, most, bytesMost)
		return p.stream, lines, last, err
	}
	return "", nil, last, nil
}

// cut reads records of one part behind a place, and holds them against the hash there.
func (d *disk) cut(p *part, from place, most int, bytesMost int64) ([][]byte, place, error) {
	at, begin := int(from.Seq+1-p.first), int64(0)
	if at > 0 {
		begin = p.ends[at-1]
	}
	to := at + 1
	for to < len(p.ends) && to-at < most && p.ends[to]-begin <= bytesMost {
		to++
	}
	f, err := os.Open(d.path(p))
	if err != nil {
		return nil, place{}, err
	}
	defer func() { _ = f.Close() }()
	all := make([]byte, p.ends[to-1]-begin)
	if _, err := f.ReadAt(all, begin); err != nil {
		return nil, place{}, err
	}
	lines := bytes.Split(bytes.TrimSuffix(all, []byte{'\n'}), []byte{'\n'})
	before := ""
	if from.Seq > 0 {
		before = from.Hash.String()
	}
	last := place{Stream: p.stream, Seq: from.Seq}
	for _, line := range lines {
		last.Seq++
		last.Hash, err = record.Envelope{Schema: record.SchemaService, Sender: d.device, Stream: p.stream, Sequence: last.Seq, Prev: before}.Check(line, nil)
		if err != nil {
			return nil, place{}, fmt.Errorf("%w: record %d of %s", ErrDamaged, last.Seq, p.stream)
		}
		before = last.Hash.String()
	}
	if last.Seq != from.Seq+int64(to-at) {
		return nil, place{}, fmt.Errorf("%w: %s has another number of records", ErrDamaged, filepath.Base(f.Name()))
	}
	return lines, last, nil
}

// waiting counts the records behind a place, without those of the streams that skip names.
func (d *disk) waiting(from place, skip func(stream string) bool) (n int64, err error) {
	for i, p := range d.parts {
		if p.stream < from.Stream || skip(p.stream) {
			continue
		}
		last := int64(0)
		switch {
		case p.read():
			last = p.last.Seq
		case i+1 < len(d.parts) && d.parts[i+1].stream == p.stream:
			last = d.parts[i+1].first - 1
		default:
			if err := d.load(p, false); err != nil {
				return 0, err
			}
			last = p.last.Seq
		}
		begin := p.first - 1
		if p.stream == from.Stream {
			begin = max(begin, from.Seq)
		}
		n += max(0, last-begin)
	}
	return n, nil
}

// ends gives the newest record of each stream that is still in the folder and not behind a place, the oldest stream first.
func (d *disk) ends(upTo place) (out []place, err error) {
	for i, p := range d.parts {
		if p.stream > upTo.Stream || i+1 < len(d.parts) && d.parts[i+1].stream == p.stream {
			continue
		}
		if p.stream == upTo.Stream {
			return append(out, upTo), nil
		}
		if !p.read() {
			if err := d.load(p, false); err != nil {
				return nil, err
			}
		}
		out = append(out, p.last)
	}
	return out, nil
}

// at gives the place of a record that is still in the folder.
func (d *disk) at(stream string, seq int64) (place, bool, error) {
	if seq == 0 {
		there := slices.ContainsFunc(d.parts, func(p *part) bool { return p.stream == stream && p.first == 1 })
		return place{Stream: stream}, there, nil
	}
	for i, p := range d.parts {
		if p.stream != stream || p.first > seq || i+1 < len(d.parts) && d.parts[i+1].stream == stream && d.parts[i+1].first <= seq {
			continue
		}
		if !p.read() {
			if err := d.load(p, false); err != nil {
				return place{}, false, err
			}
		}
		if seq > p.last.Seq {
			return place{}, false, nil
		}
		f, err := os.Open(d.path(p))
		if err != nil {
			return place{}, false, err
		}
		defer func() { _ = f.Close() }()
		begin := int64(0)
		if k := seq - p.first; k > 0 {
			begin = p.ends[k-1]
		}
		line := make([]byte, p.ends[seq-p.first]-begin-1)
		if _, err := f.ReadAt(line, begin); err != nil {
			return place{}, false, err
		}
		return place{Stream: stream, Seq: seq, Hash: record.HashOf(line)}, true, nil
	}
	return place{}, false, nil
}

// drop removes the parts that are held as a whole and that nobody wrote to since a time. The newest part stays: the next
// record needs the hash of its last one. So does every part of a stream that keep names.
func (d *disk) drop(held place, before time.Time, keep func(stream string) bool) error {
	for i := 0; i+1 < len(d.parts); {
		p, next := d.parts[i], d.parts[i+1]
		if p.stream > held.Stream || p.stream == held.Stream && (next.stream != p.stream || next.first-1 > held.Seq) {
			return nil
		}
		if keep(p.stream) {
			i++
			continue
		}
		is, err := os.Stat(d.path(p))
		if err != nil {
			return err
		}
		if !is.ModTime().Before(before) {
			return nil
		}
		if err := os.Remove(d.path(p)); err != nil {
			return err
		}
		d.parts = slices.Delete(d.parts, i, i+1)
	}
	return nil
}

func (d *disk) close() {
	if d.open != nil {
		_ = d.open.Close()
	}
	d.open, d.broken = nil, ErrClosed
}

// syncDir makes the names in a folder durable.
func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	return f.Sync()
}

// replace writes a file whole or not at all.
func replace(path string, content []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+"-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(f.Name()) }()
	_, err = f.Write(content)
	if err == nil {
		err = f.Sync()
	}
	if closed := f.Close(); err == nil {
		err = closed
	}
	if err == nil {
		err = os.Rename(f.Name(), path)
	}
	if err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

const base32 = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

// newStream makes the id of a stream. It sorts behind the one before it, also when the clock stepped back.
func newStream(now time.Time, before string) string {
	ms := uint64(now.UnixMilli())
	if body := strings.TrimPrefix(before, "run_"); len(body) == 26 {
		last := uint64(0)
		for _, c := range body[:10] {
			last = last<<5 | uint64(strings.IndexRune(base32, c))
		}
		ms = max(ms, last+1)
	}
	random := make([]byte, 16)
	_, _ = rand.Read(random) // never fails
	out := make([]byte, 26)
	for i := 9; i >= 0; i-- {
		out[i] = base32[ms&31]
		ms >>= 5
	}
	for i := range random {
		out[10+i] = base32[random[i]&31]
	}
	return "run_" + string(out)
}

// uuid makes a UUID of a version, of 7 with a time.
func uuid(version byte, now time.Time) string {
	b := make([]byte, 16)
	_, _ = rand.Read(b) // never fails
	if version == 7 {
		var ms [8]byte
		binary.BigEndian.PutUint64(ms[:], uint64(now.UnixMilli()))
		copy(b, ms[2:])
	}
	b[6], b[8] = b[6]&0x0f|version<<4, b[8]&0x3f|0x80
	h := hex.EncodeToString(b)
	return strings.Join([]string{h[:8], h[8:12], h[12:16], h[16:20], h[20:]}, "-")
}
