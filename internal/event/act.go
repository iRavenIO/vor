package event

import "github.com/iRavenIO/aviary/go/record"

// Act is the action of the event that says that something was done, or was refused, held or only tried. The place that did
// it sends it: who asked, under which rule, with which evidence.
const Act = "act"

// The results of an act.
const (
	Sent    = "sent"
	Refused = "refused"
	Held    = "held"
	Unknown = "unknown"
)

var actForm = []form{
	// The digest is that of the canonical request.
	{name: "subject", need: true, in: []form{{name: "digest", need: true, is: digest}, {name: "action", need: true, is: action},
		{name: "class", need: true, is: oneOf("read", "write", "send", "admin")}}},
	{name: "place", need: true, in: []form{{name: "kind", need: true, is: word}, {name: "place", need: true, is: name}, {name: "id", is: name}}},
	// The owner of the run, and the client or the person that asked.
	{name: "for", need: true, is: name},
	{name: "by", need: true, is: name},
	{name: "run", is: name},
	{name: "kit", is: name},
	{name: "kit_digest", is: digest},
	{name: "rule", in: []form{{name: "policy", is: name}, {name: "version", is: count}, {name: "grant", is: name}, {name: "block", is: name}}},
	{name: "evidence", most: 32, in: []form{{name: "kind", need: true, is: oneOf("yes", "check", "judges", "record")},
		{name: "id", need: true, is: name}, {name: "by", need: true, is: name}}},
	// What the run had read until then.
	{name: "read", in: []form{{name: "trust", need: true, is: oneOf("merged", "member", "known", "stranger")}, {name: "closed", need: true, is: count}}},
	// Which act of its kind in this run it was, and the most allowed.
	{name: "count", in: []form{{name: "nth", need: true, is: count}, {name: "most", is: count}}},
	{name: "try", is: flag},
	{name: "result", need: true, in: []form{{name: "is", need: true, is: oneOf(Sent, Refused, Held, Unknown)}, {name: "rule", is: name}}},
}

// refusedBy is the one thing that the forms cannot say: a refused act names the rule that refused it, and no other does.
func refusedBy(attrs record.Value) string {
	result := attrs.Get("result")
	if (text(result, "is") == Refused) != (text(result, "rule") != "") {
		return "attrs.result.rule"
	}
	return ""
}

// Evidence is one piece of what an act stood on.
type Evidence struct{ Kind, ID, By string }

// Done is an act as the index holds it.
type Done struct {
	Digest, Action, Class     string
	PlaceKind, Place, PlaceID string
	For, By                   string
	Run, Kit, KitDigest       string
	Policy, Grant, Block      string
	PolicyVersion             int64
	Evidence                  []Evidence
	Trust                     string
	Closed, Nth, Most         int64
	Try                       bool
	Result, ResultRule        string
	// Unknown is how many members the form does not name.
	Unknown int
}

// ReadAct gives the act of a record, or false when it has none, or one that is not of the form.
func ReadAct(r record.Record) (Done, bool) {
	if is, _ := r.Get("action").Text(); is != Act {
		return Done{}, false
	}
	a := r.Get("attrs")
	wrong, unknown := Check(Act, a)
	if wrong != "" {
		return Done{}, false
	}
	out := Done{Digest: text(a, "subject", "digest"), Action: text(a, "subject", "action"), Class: text(a, "subject", "class"),
		PlaceKind: text(a, "place", "kind"), Place: text(a, "place", "place"), PlaceID: text(a, "place", "id"),
		For: text(a, "for"), By: text(a, "by"), Run: text(a, "run"), Kit: text(a, "kit"), KitDigest: text(a, "kit_digest"),
		Policy: text(a, "rule", "policy"), PolicyVersion: whole(a, "rule", "version"), Grant: text(a, "rule", "grant"), Block: text(a, "rule", "block"),
		Trust: text(a, "read", "trust"), Closed: whole(a, "read", "closed"), Nth: whole(a, "count", "nth"), Most: whole(a, "count", "most"),
		Result: text(a, "result", "is"), ResultRule: text(a, "result", "rule"), Unknown: unknown}
	out.Try, _ = a.Get("try").Bool()
	for _, e := range a.Get("evidence").Items() {
		out.Evidence = append(out.Evidence, Evidence{Kind: text(e, "kind"), ID: text(e, "id"), By: text(e, "by")})
	}
	return out, true
}
