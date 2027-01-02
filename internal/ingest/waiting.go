package ingest

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/internal/segment"
)

const (
	// waitFor is how long a record waits for its seal. After it the waiting segment is removed: it has no receipt, so its
	// sender still holds it.
	waitFor = 7 * 24 * time.Hour
	// mostWaitingStream is how many waiting segments one stream may have: all of them are entered in one block with the
	// segment that brings their seal, and a block takes 1,000 entries. mostWaitingSender keeps a listing short.
	mostWaitingStream = 900
	mostWaitingSender = 4096
	// sweepEvery is how often the old waiting segments are looked for.
	sweepEvery = time.Hour
)

// errGone says that a waiting segment was removed after it was found.
var errGone = errors.New("ingest: a waiting segment is gone")

// end is a place in a stream: a sequence and the hash of its record.
type end struct {
	seq  int64
	hash record.Hash
}

// above gives the waiting segments that begin after a sequence, in the order of their first record.
func above(all []segment.Waited, seq int64) []segment.Waited {
	var out []segment.Waited
	for _, w := range all {
		if w.First > seq {
			out = append(out, w)
		}
	}
	slices.SortFunc(out, func(a, b segment.Waited) int {
		return cmp.Or(cmp.Compare(a.First, b.First), cmp.Compare(a.Last, b.Last), cmp.Compare(a.Object, b.Object))
	})
	return out
}

// reach tells how far the waiting segments reach from a sequence, by their names alone: each begins where the held head or
// another one ends. Nothing is opened, so it says nothing of their hashes.
func reach(sorted []segment.Waited, from int64) int64 {
	ends, most := map[int64]bool{from: true}, from
	for _, w := range sorted {
		if ends[w.First-1] {
			ends[w.Last], most = true, max(most, w.Last)
		}
	}
	return most
}

func bytesOf(all []segment.Waited) (n int64) {
	for _, w := range all {
		n += w.Size
	}
	return n
}

func sizeOf(records [][]byte) (n int64) {
	for _, r := range records {
		n += int64(len(r)) + 1
	}
	return n
}

// waitingTo tells how far the records reach that wait behind a head, or 0 when none waits.
func waitingTo(mine []segment.Waited, seq int64) int64 {
	if to := reach(mine, seq); to > seq {
		return to
	}
	return 0
}

// gap is the answer to a batch that follows neither the held head nor the records that wait.
func gap(held head, mine []segment.Waited) error {
	have := map[string]any{"seq": held.seq, "waiting": waitingTo(mine, held.seq)}
	if held.seq > 0 {
		have["hash"] = held.hash.String()
	}
	return errs.New("stream_gap", map[string]any{"have": have})
}

// unreadable tells whether the error of a read says that a waiting segment is as good as not there: it is gone, or it does
// not open. Any other error is of a store that does not answer.
func unreadable(err error) bool {
	return errors.Is(err, segment.ErrMissing) || errors.Is(err, segment.ErrDamaged) || errors.Is(err, segment.ErrKeyGone) ||
		errors.Is(err, segment.ErrNewer) || errors.Is(err, segment.ErrRefused)
}

// opened reads a waiting segment and checks every record of it again, as those of a batch are checked. ok is false for one
// that is gone or is not what its name says.
func (s *Service) opened(ctx context.Context, stream segment.Stream, schema string, w segment.Waited) (c segment.Content, ok bool, err error) {
	c, err = s.Segments.ReadWaiting(ctx, stream, w)
	if err != nil {
		if unreadable(err) {
			err = nil
		}
		return segment.Content{}, false, err
	}
	if c.RecordSchema != schema || c.First != w.First || c.Last != w.Last {
		return segment.Content{}, false, nil
	}
	prev, last, err := links(Batch{Device: stream.Device, Stream: stream.ID, RecordSchema: c.RecordSchema, First: c.First, Records: c.Records})
	if err != nil || prev != c.Prev || last != c.Head {
		return segment.Content{}, false, nil
	}
	return c, true, nil
}

// way finds the waiting segments that link the held head to a place, in their order. Two segments may say different
// things of the same records: no seal has said which is right, so every one is tried. ok is false when no chain of
// segments links the two.
func (s *Service) way(ctx context.Context, stream segment.Stream, schema string, held head, mine []segment.Waited, to end) (out []segment.Waited, ok bool, err error) {
	type ends struct{ prev, head record.Hash }
	read, dead := map[string]*ends{}, map[end]bool{}
	var walk func(to end) ([]segment.Waited, bool, error)
	walk = func(to end) ([]segment.Waited, bool, error) {
		if to.seq == held.seq {
			return nil, to.hash == held.hash, nil
		}
		if dead[to] {
			return nil, false, nil
		}
		for _, w := range mine {
			if w.Last != to.seq {
				continue
			}
			is, known := read[w.Object]
			if !known {
				c, ok, err := s.opened(ctx, stream, schema, w)
				if err != nil {
					return nil, false, err
				}
				if ok {
					is = &ends{c.Prev, c.Head}
				}
				read[w.Object] = is
			}
			if is == nil || is.head != to.hash {
				continue
			}
			rest, ok, err := walk(end{w.First - 1, is.prev})
			if err != nil {
				return nil, false, err
			}
			if ok {
				return append(rest, w), true, nil
			}
		}
		dead[to] = true
		return nil, false, nil
	}
	return walk(to)
}

// follows tells whether a stretch that will wait follows the held head or a waiting segment.
func (s *Service) follows(ctx context.Context, stream segment.Stream, schema string, held head, mine []segment.Waited, from end) error {
	if from.seq == held.seq {
		if from.hash != held.hash {
			return refusal(reasonLink, from.seq+1)
		}
		return nil
	}
	found := false
	for _, w := range mine {
		if w.Last != from.seq {
			continue
		}
		c, ok, err := s.opened(ctx, stream, schema, w)
		if err != nil {
			return s.away(ctx, err)
		}
		if ok && c.Head == from.hash {
			return nil
		}
		found = found || ok
	}
	if found {
		return refusal(reasonLink, from.seq+1)
	}
	return gap(held, mine)
}

// shelve lets a stretch wait for its seal. mine are the waiting segments of its stream that stay, and others is what the
// other streams of the sender have waiting: bytes and segments. A stretch that waits already is not written again.
func (s *Service) shelve(ctx context.Context, stream segment.Stream, c segment.Content, mine []segment.Waited, others int64, count int) error {
	for _, w := range mine {
		if w.First != c.First || w.Last != c.Last {
			continue
		}
		same, ok, err := s.opened(ctx, stream, c.RecordSchema, w)
		if err != nil {
			return s.away(ctx, err)
		}
		if ok && same.Prev == c.Prev && same.Head == c.Head {
			return nil
		}
	}
	size, waits := sizeOf(c.Records), bytesOf(mine)
	if len(mine) >= mostWaitingStream || count+len(mine) >= mostWaitingSender || waits+size > s.MaxWaiting() || others+waits+size > s.MaxWaitingSender() {
		return errs.New("batch_too_large", map[string]any{"reason": "waiting"})
	}
	_, err := s.Segments.Write(ctx, segment.Waiting, stream, s.Clock.Now(), c)
	if errors.Is(err, segment.ErrDamaged) || errors.Is(err, segment.ErrKeyGone) {
		return err
	}
	if err != nil {
		return s.away(ctx, err)
	}
	return nil
}

// Sweep removes the waiting segments that are older than seven days, and the deletions that nobody confirmed in time. Only
// this removes segments by age, only under wait/, and for them it asks nothing but the store.
func (s *Service) Sweep(ctx context.Context) {
	n, err := s.Segments.RemoveOld(ctx, s.Clock.Now().Add(-waitFor))
	if err != nil {
		logx.Event(ctx, "ingest.waiting_not_swept", logx.ErrorKind("store"))
	}
	if n > 0 {
		s.aged.Add(int64(n))
		logx.Event(ctx, "ingest.waiting_removed")
	}
	if err := s.Asking.Rows.Sweep(ctx); err != nil && ctx.Err() == nil {
		logx.Event(ctx, "deletions.asked_not_swept", logx.ErrorKind("store"))
	}
}

// Aged is how many waiting segments this copy removed for their age, since its start.
func (s *Service) Aged() float64 { return float64(s.aged.Load()) }

// Ignored is how many signed headers of senders proved nothing, since the last start of the ledger in this copy.
func (s *Service) Ignored() float64 {
	if l, ok := s.Ledger.(interface{ Ignored() int64 }); ok {
		return float64(l.Ignored())
	}
	return 0
}

// RunSweep sweeps at once and then each hour, until ctx ends.
func (s *Service) RunSweep(ctx context.Context) {
	tick := time.NewTicker(sweepEvery)
	defer tick.Stop()
	for {
		s.Sweep(ctx)
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
