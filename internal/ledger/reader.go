package ledger

import (
	"bufio"
	"context"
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
	return b, nil
}

// Blocks calls each with every block after n, in order and checked against the one before it.
func (r Reader) Blocks(ctx context.Context, n int64, each func(b *Block) error) error {
	var last *Block
	return r.after(ctx, n, func(found int64) error {
		if found != n+1 {
			return &damaged{n + 1, errMissing}
		}
		b, err := r.Block(ctx, found)
		if err != nil {
			return err
		}
		if last != nil {
			if err := b.Follows(last.Header, last.Hash); err != nil {
				return &damaged{found, err}
			}
		}
		n, last = found, b
		return each(b)
	})
}

// hash reads the header of a block alone and gives its hash.
func (r Reader) hash(ctx context.Context, n int64) (record.Hash, error) {
	body, err := r.Objects.Get(ctx, Key(n))
	if err != nil {
		return record.Hash{}, unavailable(err)
	}
	defer func() { _ = body.Close() }()
	line, err := bufio.NewReader(io.LimitReader(body, maxHeader)).ReadBytes('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return record.Hash{}, unavailable(err)
	}
	signed, _, err := firstLine(line)
	if err != nil {
		return record.Hash{}, &damaged{n, err}
	}
	keys, err := r.keysOf(ctx, n, signed)
	if err != nil {
		return record.Hash{}, err
	}
	h, hash, err := openHeader(signed, keys)
	if err != nil {
		return record.Hash{}, &damaged{n, err}
	}
	if h.N != n {
		return record.Hash{}, &damaged{n, errors.New("its number is not its name")}
	}
	return hash, nil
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
