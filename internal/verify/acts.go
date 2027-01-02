package verify

import (
	"fmt"
	"maps"
	"slices"

	"github.com/iRavenIO/aviary/go/record"
)

// FaultRetention: something ended before the floor of its class allowed it, or a class was made weaker.
const FaultRetention = "retention"

// FaultState: an entry names another digest of the classes and the holds than the one that the entries give.
const FaultState = "state"

// FaultEnded: the first part of the stream ended, and this version cannot check the rest of the run file.
const FaultEnded = "ended"

// day is a day in microseconds, the unit of a block's time.
const day = int64(24 * 60 * 60 * 1_000_000)

// Who holds openings: what a reference stood for, as somebody gave it in a file. An opening is never taken as true
// without the commitment of a person entry that it hashes to.
type Who map[string][]Opening

// Opening is one opening of a reference.
type Opening struct {
	Kind, Name string
	Commit     record.Hash
}

// ReadWho reads a file of openings: one to a line, {"ref":"vp_...","opening":{"id","kind","name","salt"}}.
func ReadWho(data []byte) (Who, error) {
	all, err := lines(data)
	if err != nil {
		return nil, err
	}
	out := Who{}
	for i, line := range all {
		v, err := record.Parse(line, MaxLine)
		if err != nil || v.Kind() != record.Object {
			return nil, formless("line %d of the openings is no object", i+1)
		}
		ref, named := v.Get("ref").Text()
		opening := v.Get("opening")
		ok := named && opening.Kind() == record.Object && len(opening.Members()) == 4
		for _, name := range []string{"id", "kind", "name", "salt"} {
			_, is := opening.Get(name).Text()
			ok = ok && is
		}
		if !ok {
			return nil, formless("line %d of the openings has not a reference and the four members of an opening", i+1)
		}
		text, err := opening.Canonical()
		if err != nil {
			return nil, formless("line %d of the openings cannot be written in its canonical form", i+1)
		}
		kind, _ := opening.Get("kind").Text()
		name, _ := opening.Get("name").Text()
		out[ref] = append(out[ref], Opening{Kind: kind, Name: name, Commit: record.HashOf(text)})
	}
	return out, nil
}

// change is what a retention entry says of a class, and from when it counts.
type change struct {
	from, min int64
	ground    string
}

// received is a segment entry as the floor needs it.
type received struct {
	first, last, block, at int64
	class                  string
}

// acts is what the entries of a ledger said so far, as far as a later entry is judged by it.
type acts struct {
	who Who
	// commits are the commitments of the person entries, by reference.
	commits  map[string][]record.Hash
	classes  map[string][]change
	segments map[string][]received
	// stamped are the numbers of the blocks that hold a time from outside.
	stamped []int64
	// whole says that every block is read. The evidence of a run has only some, which do not give the state.
	whole bool
	// rules and holds are what the member state of an entry is the digest of.
	rules map[string][]record.Value
	holds map[string]record.Value
	// judged tells that a floor was held against a time, and own that no time from outside lay between.
	judged, own bool
}

func newActs(who Who) *acts {
	return &acts{who: who, commits: map[string][]record.Hash{}, classes: map[string][]change{}, segments: map[string][]received{},
		rules: map[string][]record.Value{}, holds: map[string]record.Value{}}
}

func streamOf(e Entry) string { return e.text("device_id") + "\x00" + e.text("stream") }

// class gives the floor and the ground of a class at a time: what the newest entry says that counts by then.
func (a *acts) class(name string, at int64) change {
	var out change
	for _, c := range a.classes[name] {
		if c.from <= at {
			out = c
		}
	}
	return out
}

// actor says who an entry names in a member: the person that an opening proves, or that nobody opened it.
func (a *acts) actor(by record.Value) string {
	kind, _ := by.Get("kind").Text()
	ref, has := by.Get("ref").Text()
	switch {
	case kind == "system":
		return "the system"
	case !has:
		return "actor not opened"
	}
	for _, o := range a.who[ref] {
		if slices.Contains(a.commits[ref], o.Commit) {
			return fmt.Sprintf("%s %q (%s)", o.Kind, o.Name, ref)
		}
	}
	return fmt.Sprintf("actor not opened (%s)", ref)
}

// both names who did something, and who confirmed it where two persons did.
func (a *acts) both(e Entry) string {
	out := a.actor(e.Value.Get("by"))
	if second := e.Value.Get("second"); second.Kind() != record.Absent {
		out += ", confirmed by " + a.actor(second)
	}
	return out
}

// picked gives an object with these members of an entry, as far as it has them.
func picked(e Entry, names ...string) record.Value {
	var members []record.Member
	for _, name := range names {
		if v := e.Value.Get(name); v.Kind() != record.Absent {
			members = append(members, record.Field(name, v))
		}
	}
	return record.ObjectValue(members...)
}

// state is the digest of the classes and the holds that stand, as docs/format.md defines it.
func (a *acts) state() string {
	var classes, holds []record.Value
	for _, name := range slices.Sorted(maps.Keys(a.rules)) {
		classes = append(classes, record.ObjectValue(record.Field("class", record.TextValue(name)), record.Field("changes", record.ArrayValue(a.rules[name]...))))
	}
	for _, id := range slices.Sorted(maps.Keys(a.holds)) {
		holds = append(holds, a.holds[id])
	}
	line, err := record.ObjectValue(record.Field("classes", record.ArrayValue(classes...)), record.Field("holds", record.ArrayValue(holds...))).Canonical()
	if err != nil {
		return ""
	}
	return "sha384:" + record.DigestOf(line).SHA384
}

// stated takes an entry into the classes and the holds, and holds the state that it names against the one after it. An
// entry that names none is not checked.
func (a *acts) stated(b Block, e Entry) *Found {
	switch e.Kind {
	case kindRetention:
		a.rules[e.text("class")] = append(a.rules[e.text("class")], picked(e, "ground", "min_days", "max_days", "from"))
	case kindWithdrawn:
		// see says when there is no such change.
		if all := a.rules[e.text("class")]; len(all) > 1 {
			a.rules[e.text("class")] = all[:len(all)-1]
		} else {
			delete(a.rules, e.text("class"))
		}
	case kindHold:
		a.holds[e.text("id")] = picked(e, "id", "scope", "device_id", "stream", "ref")
	case kindRelease:
		delete(a.holds, e.text("hold"))
	case kindChecked:
	default:
		return nil
	}
	if state := e.text("state"); a.whole && state != "" && state != a.state() {
		return &Found{Kind: FaultState, Block: b.N, Detail: "the state of the entry " + e.Kind + " is not that of the classes and the holds after it"}
	}
	return nil
}

// see takes an entry into the state. It gives a fault when the entry is one that the entries before it forbid.
func (a *acts) see(b Block, e Entry) *Found {
	if e.Kind == kindWithdrawn && a.whole {
		// Once a change counts, taking it back would lower a floor.
		all := a.classes[e.text("class")]
		if len(all) == 0 || all[len(all)-1].from != e.whole("from") || b.At >= e.whole("from") {
			return &Found{Kind: FaultRetention, Block: b.N, Detail: fmt.Sprintf("a change of the class %s is withdrawn that does not wait for its time", e.text("class"))}
		}
	}
	if found := a.stated(b, e); found != nil {
		return found
	}
	switch e.Kind {
	case kindPerson:
		if commit, ok := record.ParseHash(e.text("commit")); ok {
			a.commits[e.text("ref")] = append(a.commits[e.text("ref")], commit)
		}
	case "timestamp":
		a.stamped = append(a.stamped, b.N)
	case kindSegment:
		class := e.text("class")
		if class == "" {
			class = "default"
		}
		a.segments[streamOf(e)] = append(a.segments[streamOf(e)], received{first: e.whole("first"), last: e.whole("last"), block: b.N, at: b.At, class: class})
	case kindRetention:
		name, next := e.text("class"), change{from: e.whole("from"), min: e.whole("min_days"), ground: e.text("ground")}
		if next.from == 0 {
			next.from = b.At
		}
		if before := a.classes[name]; len(before) > 0 {
			last := before[len(before)-1]
			if next.min < last.min {
				return &Found{Kind: FaultRetention, Block: b.N, Detail: fmt.Sprintf("the class %s goes from %d days to %d", name, last.min, next.min)}
			}
			if next.ground == "policy" && (last.ground == "law" || last.ground == "claims") {
				return &Found{Kind: FaultRetention, Block: b.N, Detail: fmt.Sprintf("the ground of the class %s goes from %s to policy", name, last.ground)}
			}
		}
		a.classes[name] = append(a.classes[name], next)
	case kindWithdrawn:
		if all := a.classes[e.text("class")]; len(all) > 0 && all[len(all)-1].from == e.whole("from") {
			a.classes[e.text("class")] = all[:len(all)-1]
		}
	case kindTombstone:
		if e.text("stream") == "" {
			return nil
		}
		first, last := e.whole("first"), e.whole("last")
		for _, s := range a.segments[streamOf(e)] {
			if s.last < first || s.first > last {
				continue
			}
			class := a.class(s.class, b.At)
			if class.min == 0 {
				continue
			}
			a.judged = true
			if !slices.ContainsFunc(a.stamped, func(n int64) bool { return n > s.block && n < b.N }) {
				a.own = true
			}
			if b.At >= s.at+class.min*day {
				continue
			}
			// An erasure in a class that the organisation chose itself is said and is no fault.
			if e.text("cause") == "erasure" && class.ground == "policy" {
				continue
			}
			return &Found{Kind: FaultRetention, Block: b.N, Detail: fmt.Sprintf("the records %d to %d were received in block %d and ended before the %d days of the class %s",
				s.first, s.last, s.block, class.min, s.class)}
		}
	}
	return nil
}

// early tells whether a tombstone ends something under the floor of its class: the one case that is no fault.
func (a *acts) early(b Block, e Entry) bool {
	for _, s := range a.segments[streamOf(e)] {
		if s.last < e.whole("first") || s.first > e.whole("last") {
			continue
		}
		if class := a.class(s.class, b.At); b.At < s.at+class.min*day {
			return true
		}
	}
	return false
}

// name says a tombstone or a fork in words. The state is the one before the entry was seen.
func (a *acts) name(r *Report, b Block, e Entry) {
	switch {
	case e.Kind == kindFork:
		r.say("block %d of %s: device %s showed another record %d of the stream %s than the one that is held", b.N, when(b.At),
			e.text("device_id"), e.whole("seq"), e.text("stream"))
	case e.Kind != kindTombstone:
	case e.text("stream") == "" && e.text("ref") == "" && e.text("note") != "":
		r.say("block %d of %s: a tombstone ends the note %s (%s), by %s", b.N, when(b.At), e.text("note"), e.text("cause"), a.actor(e.Value.Get("by")))
	case e.text("stream") == "":
		r.say("block %d of %s: a tombstone ends the person %s, by %s", b.N, when(b.At), e.text("ref"), a.actor(e.Value.Get("by")))
	case e.whole("first") == 1 && e.text("cause") == "retention":
		r.say("records 1 to %d ended by retention on %s (stream %s of device %s, block %d)", e.whole("last"), when(b.At), e.text("stream"),
			e.text("device_id"), b.N)
	default:
		cause := e.text("cause")
		if cause == "" {
			cause = "no cause named"
		}
		r.say("block %d of %s: a tombstone ends the records %d to %d of the stream %s of device %s (%s), by %s", b.N, when(b.At), e.whole("first"),
			e.whole("last"), e.text("stream"), e.text("device_id"), cause, a.both(e))
		if cause == "erasure" && a.early(b, e) {
			r.say("block %d: this erasure ended records before the floor of a class whose ground is policy", b.N)
		}
	}
}

// rests says what the check of the floors rests on.
func (a *acts) rests(r *Report) {
	switch {
	case !a.judged:
	case a.own:
		r.say("the floors were held against times that are the installation's own clock")
	default:
		r.say("a time from outside lies between each receipt and the end that was held against its floor")
	}
}
