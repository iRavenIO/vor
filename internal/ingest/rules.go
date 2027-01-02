package ingest

import (
	"crypto/sha512"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

// The kinds that say what a deletion is judged by.
const (
	kindRetention = ledger.KindRetention
	kindWithdrawn = ledger.KindWithdrawn
	kindHold      = ledger.KindHold
	kindRelease   = ledger.KindRelease
	kindChecked   = ledger.KindChecked
)

// errRule says that an entry of these kinds is not one that the entries before it allow.
var errRule = errors.New("the entry does not fit the classes and the holds that stand")

func init() {
	errs.Register("retained", 409, "The records are younger than the class of their sender keeps them. details.until says when they may be deleted.")
	errs.Register("held", 409, "A hold stands over what was to be deleted. details.hold names it.")
	errs.Register("state_unknown", 503, "The classes and the holds are being read again from the ledger. Nothing is deleted until then.")
}

func ruled(kind string) bool {
	return kind == kindRetention || kind == kindWithdrawn || kind == kindHold || kind == kindRelease || kind == kindChecked
}

// rules are the classes with every change of them, and the holds that stand, as the ledger says up to a block.
type rules struct {
	classes map[string][]domain.ClassChange
	holds   map[string]domain.Hold
}

func newRules() rules {
	return rules{classes: map[string][]domain.ClassChange{}, holds: map[string]domain.Hold{}}
}

func (r rules) clone() rules {
	out := rules{classes: make(map[string][]domain.ClassChange, len(r.classes)), holds: maps.Clone(r.holds)}
	for name, changes := range r.classes {
		out.classes[name] = slices.Clone(changes)
	}
	return out
}

// rulesOf makes the rules that rows of the tables say.
func rulesOf(changes []domain.ClassChange, holds []domain.Hold) rules {
	out := newRules()
	slices.SortFunc(changes, func(a, b domain.ClassChange) int {
		if a.Block != b.Block {
			return int(a.Block - b.Block)
		}
		return a.Place - b.Place
	})
	for _, c := range changes {
		out.classes[c.Class] = append(out.classes[c.Class], c)
	}
	for _, h := range holds {
		out.holds[h.ID] = h
	}
	return out
}

// digest is the member state of an entry: SHA-384 over the canonical JSON of the classes, each with its changes in the
// order of the ledger, and the holds that stand, in the order of their ids. A change has from only when its entry names
// one, so the digest does not hang on the time of a block.
func (r rules) digest() string {
	classes, holds := r.lists()
	line, err := record.ObjectValue(record.Field("classes", record.ArrayValue(classes...)), record.Field("holds", record.ArrayValue(holds...))).Canonical()
	if err != nil {
		return "" // no such value: the members are texts and whole numbers
	}
	sum := sha512.Sum384(line)
	return "sha384:" + hex.EncodeToString(sum[:])
}

// lists gives the classes and the holds as the digest takes them.
func (r rules) lists() (classes, holds []record.Value) {
	text := func(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }
	whole := func(name string, value int64) record.Member { return record.Field(name, record.WholeValue(value)) }
	for _, name := range slices.Sorted(maps.Keys(r.classes)) {
		var changes []record.Value
		for _, c := range r.classes[name] {
			members := []record.Member{text("ground", c.Ground), whole("min_days", c.MinDays)}
			if c.MaxDays != 0 {
				members = append(members, whole("max_days", c.MaxDays))
			}
			if c.From != 0 {
				members = append(members, whole("from", c.From))
			}
			changes = append(changes, record.ObjectValue(members...))
		}
		classes = append(classes, record.ObjectValue(text("class", name), record.Field("changes", record.ArrayValue(changes...))))
	}
	for _, id := range slices.Sorted(maps.Keys(r.holds)) {
		h := r.holds[id]
		members := []record.Member{text("id", h.ID), text("scope", h.Scope)}
		for name, value := range map[string]string{"device_id": h.Device, "stream": h.Stream, "ref": h.Ref} {
			if value != "" {
				members = append(members, text(name, value))
			}
		}
		holds = append(holds, record.ObjectValue(members...))
	}
	return classes, holds
}

// fold takes an entry of block n, which has the time at, into the rules. It gives errRule for one that the rules before
// it forbid, and leaves the rules as they were then. An entry of another kind changes nothing.
func (r rules) fold(e ledger.Entry, n int64, place int, at int64) error {
	text := func(name string) string { t, _ := e.Value.Get(name).Text(); return t }
	if ruled(e.Kind) {
		// A member that says nothing is left out, so that one state has one digest.
		for _, m := range e.Value.Members() {
			t, isText := m.Value.Text()
			n, isWhole := m.Value.Whole()
			if (isText && t == "") || (isWhole && n == 0 && m.Name != "min_days" && m.Name != "faults") {
				return fmt.Errorf("%w: the member %s says nothing", errRule, m.Name)
			}
		}
	}
	switch e.Kind {
	case kindRetention:
		name := text("class")
		minDays, has := e.Value.Get("min_days").Whole()
		maxDays, _ := e.Value.Get("max_days").Whole()
		from, _ := e.Value.Get("from").Whole()
		ground := text("ground")
		if name == "" || !has || minDays < 0 || maxDays < 0 || (maxDays != 0 && maxDays < minDays) ||
			!slices.Contains([]string{"law", "claims", "policy"}, ground) {
			return fmt.Errorf("%w: a retention entry has not its members", errRule)
		}
		if before := r.classes[name]; len(before) > 0 {
			last := before[len(before)-1]
			// A floor only rises, and a ground that the law or a claim gives does not become the organisation's own.
			if minDays < last.MinDays || (ground == "policy" && last.Ground != "policy") {
				return fmt.Errorf("%w: the floor or the ground of the class goes down", errRule)
			}
		}
		r.classes[name] = append(r.classes[name], domain.ClassChange{Class: name, From: from, At: at, MinDays: minDays, MaxDays: maxDays,
			Ground: ground, Block: n, Place: place})
	case kindWithdrawn:
		changes := r.classes[text("class")]
		from, _ := e.Value.Get("from").Whole()
		if len(changes) == 0 || from == 0 || changes[len(changes)-1].From != from || at >= from {
			return fmt.Errorf("%w: a withdrawal names no change that waits", errRule)
		}
		if changes = changes[:len(changes)-1]; len(changes) == 0 {
			delete(r.classes, text("class"))
		} else {
			r.classes[text("class")] = slices.Clip(changes)
		}
	case kindHold:
		h := domain.Hold{ID: text("id"), Scope: text("scope"), Device: text("device_id"), Stream: text("stream"), Ref: text("ref"), Block: n, Place: place}
		if _, stands := r.holds[h.ID]; h.ID == "" || h.Scope == "" || stands {
			return fmt.Errorf("%w: a hold has no id or no scope, or it stands already", errRule)
		}
		r.holds[h.ID] = h
	case kindRelease:
		id := text("hold")
		if _, stands := r.holds[id]; !stands {
			return fmt.Errorf("%w: a release names a hold that does not stand", errRule)
		}
		delete(r.holds, id)
	}
	return nil
}

// class gives what counts for a class at a time: the newest change that counts by then. The zero change has no floor.
func (r rules) class(name string, at int64) domain.ClassChange {
	return domain.ClassAt(r.classes[name], at)
}

// span is what one segment entry says of its stream, and the time of its block.
type span struct {
	first, last int64
	head        record.Hash
	key, class  string
	at          int64
}

// history is every segment entry of a stream, in order from record 1, as the chain has them.
type history struct {
	device, stream string
	// owner is the reference of the owner of the sender, which a hold on a person names.
	owner string
	spans []span
	// ended is the last record that a tombstone ended, or 0.
	ended int64
	// closed says that a tombstone ended the whole stream, so that it takes nothing more.
	closed bool
}

// with gives the history with the segment of one more entry, if it is the next one.
func (h history) with(e ledger.Entry, at int64) history {
	_, s := stretchOf(e)
	if !s.ok || s.first != h.last()+1 {
		return h
	}
	text := func(name string) string { t, _ := e.Value.Get(name).Text(); return t }
	class := text("class")
	if class == "" {
		class = domain.DefaultClass
	}
	h.spans = append(slices.Clip(h.spans), span{first: s.first, last: s.last, head: s.head, key: text("key"), class: class, at: at})
	return h
}

// take gives the history with what a block says of the stream.
func (h history) take(b *ledger.Block) history {
	for _, e := range b.Entries {
		if stretchID(e) != (streamID{h.device, h.stream}) {
			continue
		}
		h = h.entry(e, b.At)
	}
	return h
}

// entry gives the history with what an entry of the stream says.
func (h history) entry(e ledger.Entry, at int64) history {
	switch e.Kind {
	case ledger.KindSegment:
		return h.with(e, at)
	case ledger.KindTombstone:
		if _, one := stretchOf(e); one.ok {
			h.ended = max(h.ended, one.last)
			h.closed = h.closed || (one.last >= h.last() && !byAge(e))
		}
	}
	return h
}

func (h history) last() int64 {
	if len(h.spans) == 0 {
		return 0
	}
	return h.spans[len(h.spans)-1].last
}

// ends tells whether the records 1 to last can end: last is the last record of a segment, and no later segment has a
// data key of an earlier one. It gives the hash of record last.
func (h history) ends(last int64) (record.Hash, bool) {
	for i, s := range h.spans {
		if s.last != last {
			continue
		}
		for _, later := range h.spans[i+1:] {
			if slices.ContainsFunc(h.spans[:i+1], func(before span) bool { return before.key == later.key }) {
				return record.Hash{}, false
			}
		}
		return s.head, true
	}
	return record.Hash{}, false
}

// keys gives the data keys of the records 1 to last.
func (h history) keys(last int64) []string {
	var out []string
	for _, s := range h.spans {
		if s.last <= last && !slices.Contains(out, s.key) {
			out = append(out, s.key)
		}
	}
	return out
}

const day = 24 * time.Hour

// forbidsNote tells why a note may not end now: a hold over everything stands. A note is of no stream.
func (r rules) forbidsNote() error {
	for _, id := range slices.Sorted(maps.Keys(r.holds)) {
		if r.holds[id].Covers("", "", "") {
			return errs.New("held", map[string]any{"hold": id})
		}
	}
	return nil
}

// heldBy gives the hold that stands over a stream, or "".
func (r rules) heldBy(device, stream, owner string) string {
	for _, id := range slices.Sorted(maps.Keys(r.holds)) {
		if r.holds[id].Covers(device, stream, owner) {
			return id
		}
	}
	return ""
}

// floor is until when the classes of the records 1 to last keep them, in microseconds, or 0. law is the latest end of a
// floor that the law or a claim gives, which has that ground, and own that of a floor that the organisation chose itself.
type floor struct {
	law, own int64
	ground   string
}

func (r rules) floor(h history, last int64, now time.Time) (out floor) {
	for _, s := range h.spans {
		if s.first > last {
			break
		}
		class := r.class(s.class, now.UnixMicro())
		until := s.at + class.MinDays*day.Microseconds()
		switch {
		case class.MinDays == 0 || until <= now.UnixMicro():
		case class.Ground == "policy":
			out.own = max(out.own, until)
		case until > out.law:
			out.law, out.ground = until, class.Ground
		}
	}
	return out
}

// forbids tells why the records 1 to last of a stream may not end now: a hold stands over it, or a segment of them is
// younger than its class keeps it. It gives nil when nothing forbids it. An erasure that two persons want goes before a
// floor that the organisation chose itself.
func (r rules) forbids(h history, last int64, cause string, two bool, now time.Time) error {
	if id := r.heldBy(h.device, h.stream, h.owner); id != "" {
		return errs.New("held", map[string]any{"hold": id})
	}
	is := r.floor(h, last, now)
	until := is.law
	if cause != domain.CauseErasure || !two {
		until = max(until, is.own)
	}
	if until > 0 {
		return errs.New("retained", map[string]any{"until": time.UnixMicro(until).UTC().Format(time.RFC3339)})
	}
	return nil
}
