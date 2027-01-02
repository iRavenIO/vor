package event

import (
	"slices"

	"github.com/iRavenIO/aviary/go/record"
)

// The actions of the two events of a run. Whoever starts the run sends the first and the place that held it the second. A run
// that goes on after a wait has a start and an end for each part.
const (
	RunStarted = "run.started"
	RunEnded   = "run.ended"
)

// listOf is a list of at most so many values of a form.
func listOf(is func(record.Value) bool, most int) func(record.Value) bool {
	return func(v record.Value) bool {
		return v.Kind() == record.Array && len(v.Items()) <= most && !slices.ContainsFunc(v.Items(), func(one record.Value) bool { return !is(one) })
	}
}

// part is the number of a part of a run, from 1.
func part(v record.Value) bool { n, _ := v.Whole(); return n > 0 && count(v) }

// amount is a number from 0. A log holds no larger one than 2^53.
func amount(v record.Value) bool { n, ok := v.Whole(); return ok && n >= 0 }

var startForm = []form{
	{name: "run", need: true, is: name},
	{name: "part", need: true, is: part},
	// The schedule, the wish and the event that it waited for, or the person.
	{name: "origin", need: true, in: []form{{name: "kind", need: true, is: oneOf("schedule", "wish", "person", "run")}, {name: "id", need: true, is: name},
		{name: "event", is: name}}},
	{name: "for", need: true, is: name},
	{name: "scopes", is: listOf(name, 128)},
	// What the starter fixed: the ceiling, and what every call of a model needs.
	{name: "frame", in: []form{{name: "credits", is: amount}, {name: "calls", is: count}, {name: "seconds", is: count}, {name: "need", is: listOf(name, 32)}}},
	{name: "policy", most: 32, in: []form{{name: "kind", need: true, is: name}, {name: "epoch", need: true, is: amount}, {name: "seq", need: true, is: amount}}},
	{name: "kit", is: name},
	{name: "kit_digest", is: digest},
	// How strong the wall around the run is.
	{name: "level", is: word},
	{name: "tools_digest", is: digest},
	{name: "tools", is: listOf(action, 512)},
	// What each agent of the run was told at its start.
	{name: "profile", most: 64, in: []form{{name: "agent", need: true, is: name}, {name: "digest", need: true, is: digest}}},
}

var endForm = []form{
	{name: "run", need: true, is: name},
	{name: "part", need: true, is: part},
	{name: "end", need: true, is: word},
	{name: "cause", is: word},
	// How many acts the place saw, by their result.
	{name: "acts", in: []form{{name: Sent, is: count}, {name: Refused, is: count}, {name: Held, is: count}, {name: Unknown, is: count}}},
	{name: "cost", in: []form{{name: "credits", need: true, is: amount}}},
	{name: "journal_digest", is: digest},
}

// Answer is the word of the policy for one kind, by the number of its document.
type Answer struct {
	Kind       string
	Epoch, Seq int64
}

// Profile is the digest of what an agent was told.
type Profile struct{ Agent, Digest string }

// Part is a start or an end of a part of a run, as the index holds it. What the other one of the two has is empty.
type Part struct {
	Run  string
	Part int64
	// Ended tells an end from a start.
	Ended bool

	OriginKind, Origin, OriginEvent string
	For                             string
	Scopes                          []string
	Credits, Calls, Seconds         int64
	Need                            []string
	Policy                          []Answer
	Kit, KitDigest, Level           string
	ToolsDigest                     string
	Tools                           []string
	Profiles                        []Profile

	End, Cause                  string
	Sent, Refused, Held, Unsure int64
	Cost                        int64
	JournalDigest               string

	// Unknown is how many members the form does not name.
	Unknown int
}

func texts(v record.Value) (out []string) {
	for _, one := range v.Items() {
		t, _ := one.Text()
		out = append(out, t)
	}
	return out
}

// ReadPart gives the start or the end of a record, or false when it has none, or one that is not of the form.
func ReadPart(r record.Record) (Part, bool) {
	is, _ := r.Get("action").Text()
	if is != RunStarted && is != RunEnded {
		return Part{}, false
	}
	a := r.Get("attrs")
	wrong, unknown := Check(is, a)
	if wrong != "" {
		return Part{}, false
	}
	out := Part{Run: text(a, "run"), Part: whole(a, "part"), Ended: is == RunEnded, Unknown: unknown}
	if out.Ended {
		out.End, out.Cause, out.Cost, out.JournalDigest = text(a, "end"), text(a, "cause"), whole(a, "cost", "credits"), text(a, "journal_digest")
		out.Sent, out.Refused = whole(a, "acts", Sent), whole(a, "acts", Refused)
		out.Held, out.Unsure = whole(a, "acts", Held), whole(a, "acts", Unknown)
		return out, true
	}
	out.OriginKind, out.Origin, out.OriginEvent = text(a, "origin", "kind"), text(a, "origin", "id"), text(a, "origin", "event")
	out.For, out.Scopes, out.Need = text(a, "for"), texts(a.Get("scopes")), texts(a.Get("frame").Get("need"))
	out.Credits, out.Calls, out.Seconds = whole(a, "frame", "credits"), whole(a, "frame", "calls"), whole(a, "frame", "seconds")
	out.Kit, out.KitDigest, out.Level = text(a, "kit"), text(a, "kit_digest"), text(a, "level")
	out.ToolsDigest, out.Tools = text(a, "tools_digest"), texts(a.Get("tools"))
	for _, p := range a.Get("policy").Items() {
		out.Policy = append(out.Policy, Answer{Kind: text(p, "kind"), Epoch: whole(p, "epoch"), Seq: whole(p, "seq")})
	}
	for _, p := range a.Get("profile").Items() {
		out.Profiles = append(out.Profiles, Profile{Agent: text(p, "agent"), Digest: text(p, "digest")})
	}
	return out, true
}
