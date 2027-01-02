package ledger

import (
	"context"
	"errors"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/errs"
)

// Fault is an object of the ledger that is not what it should be. N is its number.
type Fault struct {
	N      int64
	Object string
	Why    error
}

// Audit is what a walk over the whole ledger found.
type Audit struct {
	// Through is the number of the last object.
	Through int64
	Faults  []Fault
	// Passed are the objects that an accepted restore passed. What they say is not part of the ledger.
	Passed map[int64]bool
}

var errGone = errors.New("the object is missing")

// Audit reads the ledger from its first block and stops at no fault: Blocks stops at the first one. each is called with every
// block that is valid by itself, also with one that a later block says was passed. An error means that the store did not
// answer, or that a block has a newer form, and then nothing is known.
func (r Reader) Audit(ctx context.Context, each func(b *Block) error) (Audit, error) {
	out := Audit{Passed: map[int64]bool{}}
	fault := func(n int64, why error) { out.Faults = append(out.Faults, Fault{n, Key(n), why}) }
	type link struct {
		header Header
		hash   record.Hash
	}
	// near are the newest blocks that are valid by themselves, as far back as a restore can pass.
	near := map[int64]link{}
	err := r.after(ctx, 0, func(n int64) error {
		// One fault stands for a gap, however long.
		if n != out.Through+1 {
			fault(out.Through+1, errMissing)
		}
		out.Through = n
		b, err := r.Block(ctx, n)
		delete(near, n-maxSkipped-1)
		switch {
		case errs.Is(err, "not_found"):
			fault(n, errGone)
			return nil
		case errors.Is(err, ErrBehind):
			fault(n, err)
			return nil
		case err != nil:
			return err
		}
		skipped := b.Skipped()
		for _, s := range skipped {
			digest, err := r.digest(ctx, s.N)
			switch {
			case errs.Is(err, "not_found"):
			case err != nil:
				return err
			case digest == s.Digest:
				out.Passed[s.N] = true
			default:
				fault(s.N, errors.New("it is not the object that a restore passed"))
			}
		}
		// Where the block before it is damaged or missing, that is the fault.
		if before, ok := near[n-int64(len(skipped))-1]; ok {
			if err := b.Follows(before.header, before.hash); err != nil {
				fault(n, err)
			}
		} else if n == 1 && b.Prev != (record.Hash{}) {
			fault(n, errors.New("it names a block before the first one"))
		}
		near[n] = link{b.Header, b.Hash}
		return each(b)
	})
	if err != nil {
		return Audit{}, err
	}
	kept := out.Faults[:0]
	for _, f := range out.Faults {
		if !out.Passed[f.N] {
			kept = append(kept, f)
		}
	}
	out.Faults = kept
	return out, nil
}
