package ledger

import (
	"bufio"
	"context"
	"crypto/sha512"
	"errors"
	"fmt"
	"io"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/blob"
)

// maxObject is the largest object that is read as a block.
const maxObject = 64 << 20

// maxHeader is the longest line that is read as a header: its members and up to 16 signatures.
const maxHeader = 256 << 10

// Objects is the part of the object store that the ledger needs. *blob.Store is one.
type Objects interface {
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	List(ctx context.Context, prefix, after string) ([]blob.Object, error)
	PutIfAbsent(ctx context.Context, key string, r io.Reader, size int64) (bool, error)
}

// Keys gives the receipt keys of an epoch, or none when the epoch is not known. An error means that nobody could say.
type Keys func(ctx context.Context, epoch int64) (record.Keys, error)

// Reader reads blocks.
type Reader struct {
	Objects Objects
	Keys    Keys
	// Before gives the keys that were in force before an epoch. Without it they are those of the number before.
	Before Keys
}

var (
	// ErrBehind says that the store does not hold the ledger that was written: its newest blocks are gone, are others, or
	// are no blocks. Nothing is written until a person has put it right.
	ErrBehind = errors.New("ledger_behind")
	// ErrUnavailable says that a store did not answer.
	ErrUnavailable = errors.New("ledger: a store is not available")
)

// damaged is an object in the ledger that is not the block it should be.
type damaged struct {
	n   int64
	why error
}

func (d *damaged) Error() string {
	return fmt.Sprintf("ledger_behind: block %d is damaged: %v", d.n, d.why)
}

func (d *damaged) Unwrap() error { return ErrBehind }

func unavailable(err error) error { return fmt.Errorf("%w: %w", ErrUnavailable, err) }

func (r Reader) bytes(ctx context.Context, n int64) ([]byte, error) {
	body, err := r.Objects.Get(ctx, Key(n))
	if err != nil {
		return nil, unavailable(err)
	}
	defer func() { _ = body.Close() }()
	data, err := io.ReadAll(io.LimitReader(body, maxObject+1))
	if err != nil {
		return nil, unavailable(err)
	}
	if len(data) > maxObject {
		return nil, &damaged{n, errors.New("the object is too large")}
	}
	return data, nil
}

func (r Reader) keysOf(ctx context.Context, n int64, signed []byte) (record.Keys, error) {
	epoch, err := epochOf(signed)
	if errors.Is(err, ErrNewer) {
		return nil, fmt.Errorf("%w: block %d", ErrNewer, n)
	}
	if err != nil {
		return nil, &damaged{n, err}
	}
	keys, err := r.Keys(ctx, epoch)
	if err != nil {
		return nil, unavailable(err)
	}
	return keys, nil
}

// Block reads and checks one block. That it follows the one before it is for the caller to ask.
func (r Reader) Block(ctx context.Context, n int64) (*Block, error) {
	data, err := r.bytes(ctx, n)
	if err != nil {
		return nil, err
	}
	return r.open(ctx, n, data)
}

func (r Reader) open(ctx context.Context, n int64, data []byte) (*Block, error) {
	signed, _, err := firstLine(data)
	if err != nil {
		return nil, &damaged{n, err}
	}
	keys, err := r.keysOf(ctx, n, signed)
	if err != nil {
		return nil, err
	}
	b, err := OpenBlock(n, data, keys)
	if err != nil {
		return nil, &damaged{n, err}
	}
	if err := r.vouched(ctx, b, keys); err != nil {
		return nil, err
	}
	return b, nil
}

// maxSkipped is how many objects in a row that are no blocks a restore can pass.
const maxSkipped = 1000

// walk goes over the objects of the ledger in the order of their numbers. An object that is no block, or not the next one,
// is passed only when the next block says that a restore did so.
type walk struct {
	r Reader
	// n is the number of the last object. before is the last block, or nil where that is not known.
	n      int64
	before *Header
	hash   record.Hash
	// held are the objects that are in doubt, and why says what is wrong with the first.
	held []int64
	why  error
	// over is set when nothing after the first object in doubt is read any more, because too many are, or because an earlier
	// walk was stuck at the object stuck. Then only the last number is looked for.
	over  bool
	stuck int64
}

// step reads the object of the next number. It gives no block while an object is in doubt.
func (w *walk) step(ctx context.Context, found int64) (*Block, error) {
	if found != w.n+1 && w.why == nil {
		return nil, &damaged{w.n + 1, errMissing}
	}
	if w.over = w.over || found != w.n+1; w.over {
		w.n = found
		return nil, nil
	}
	b, err := w.r.Block(ctx, found)
	if err == nil {
		err = w.fits(ctx, b)
	}
	if err == nil {
		w.n, w.before, w.hash, w.held, w.why = found, &b.Header, b.Hash, nil, nil
		return b, nil
	}
	if !errors.Is(err, ErrBehind) && !errors.Is(err, ErrNewer) {
		return nil, err
	}
	if w.why == nil {
		w.why = err
	}
	w.n, w.held = found, append(w.held, found)
	w.over = len(w.held) > maxSkipped || w.held[0] == w.stuck
	return nil, nil
}

// end tells what is wrong when no block came that settles the doubt.
func (w *walk) end() error { return w.why }

// fits checks the place of a block, and that the objects in doubt are those that it names.
func (w *walk) fits(ctx context.Context, b *Block) error {
	skipped := b.Skipped()
	switch {
	case w.before != nil:
		if err := b.Follows(*w.before, w.hash); err != nil {
			return &damaged{b.N, err}
		}
	case len(w.held) > 0 && w.held[0] == 1 && b.Prev != record.Hash{}:
		return &damaged{b.N, errors.New("it names a block before the first one")}
	}
	// Where the reading began between the objects that were passed, only the later ones were seen.
	if len(w.held) > len(skipped) || (w.before != nil && len(w.held) != len(skipped)) {
		return &damaged{b.N, errors.New("it does not name the objects before it")}
	}
	for i, s := range skipped[len(skipped)-len(w.held):] {
		if s.N != w.held[i] {
			return &damaged{b.N, errors.New("it does not name the objects before it")}
		}
		digest, err := w.r.digest(ctx, s.N)
		if err != nil {
			return err
		}
		if digest != s.Digest {
			return &damaged{s.N, errors.New("it is not the object that a restore passed")}
		}
	}
	return nil
}

// digest gives the SHA-384 hash of the bytes of an object.
func (r Reader) digest(ctx context.Context, n int64) (string, error) {
	body, err := r.Objects.Get(ctx, Key(n))
	if err != nil {
		return "", unavailable(err)
	}
	defer func() { _ = body.Close() }()
	sum := sha512.New384()
	if _, err := io.Copy(sum, body); err != nil {
		return "", unavailable(err)
	}
	return record.Hash(sum.Sum(nil)).String(), nil
}

// Blocks calls each with every block after n, in order and checked against the one before it.
func (r Reader) Blocks(ctx context.Context, n int64, each func(b *Block) error) error {
	w := walk{r: r, n: n}
	err := r.after(ctx, n, func(found int64) error {
		b, err := w.step(ctx, found)
		if err != nil || b == nil {
			return err
		}
		return each(b)
	})
	if err != nil {
		return err
	}
	return w.end()
}

// hash reads the header of a block alone and gives its hash.
func (r Reader) hash(ctx context.Context, n int64) (record.Hash, error) {
	_, hash, err := r.header(ctx, n)
	return hash, err
}

// header reads the header of a block alone and checks who signed it.
func (r Reader) header(ctx context.Context, n int64) (Header, record.Hash, error) {
	body, err := r.Objects.Get(ctx, Key(n))
	if err != nil {
		return Header{}, record.Hash{}, unavailable(err)
	}
	defer func() { _ = body.Close() }()
	line, err := bufio.NewReader(io.LimitReader(body, maxHeader)).ReadBytes('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return Header{}, record.Hash{}, unavailable(err)
	}
	signed, _, err := firstLine(line)
	if err != nil {
		return Header{}, record.Hash{}, &damaged{n, err}
	}
	keys, err := r.keysOf(ctx, n, signed)
	if err != nil {
		return Header{}, record.Hash{}, err
	}
	h, hash, err := openHeader(signed, keys)
	if err != nil {
		return Header{}, record.Hash{}, &damaged{n, err}
	}
	if h.N != n {
		return Header{}, record.Hash{}, &damaged{n, errors.New("its number is not its name")}
	}
	return h, hash, nil
}

// after calls each with the number of every object in the ledger above n, in order.
func (r Reader) after(ctx context.Context, n int64, each func(n int64) error) error {
	last := ""
	if n > 0 {
		last = Key(n)
	}
	for {
		page, err := r.Objects.List(ctx, folder, last)
		if err != nil {
			return unavailable(err)
		}
		if len(page) == 0 {
			return nil
		}
		for _, o := range page {
			if number, ok := numberOf(o.Key); ok {
				if err := each(number); err != nil {
					return err
				}
			}
		}
		last = page[len(page)-1].Key
	}
}
