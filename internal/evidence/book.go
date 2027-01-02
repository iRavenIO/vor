// Package evidence gathers what the ledger says of a period into files that a person can read and a program can check.
package evidence

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ingest"
	"github.com/iRavenIO/vor/internal/ledger"
)

// The lists of a package. Each entry of the period is in one of them, except the kinds that Left names.
const (
	Opening    = "opening.jsonl"
	NotSending = "not-sending.jsonl"
	Coverage   = "coverage.jsonl"
	Reviews    = "reviews.jsonl"
	Failures   = "failures.jsonl"
	Other      = "other.jsonl"
)

// lists says in which file the entries of a kind are.
var lists = map[string]string{
	ledger.KindSender: "senders.jsonl", ledger.KindFork: "senders.jsonl",
	"idle":           Coverage,
	ledger.KindClock: "time.jsonl", ledger.KindTimestamp: "time.jsonl",
	ledger.KindRetention: "retention.jsonl", ledger.KindWithdrawn: "retention.jsonl",
	ledger.KindHold: "holds.jsonl", ledger.KindRelease: "holds.jsonl",
	ledger.KindAccess: "access.jsonl", ledger.KindExport: "access.jsonl",
	ledger.KindReview:    Reviews,
	ledger.KindAlert:     Failures,
	ledger.KindTombstone: "deletions.jsonl",
	ledger.KindErasure:   "deletions.jsonl",
	"epoch":              "keys.jsonl",
	ledger.KindSetting:   "settings.jsonl", ledger.KindWriter: "settings.jsonl",
	ledger.KindChecked: "checks.jsonl",
	"copy":             "copies.jsonl", "repaired": "copies.jsonl",
}

// Left are the kinds that no list shows: there is one for each batch and each new name. They are in the blocks, and
// coverage.jsonl counts the batches.
var Left = []string{ledger.KindSegment, ledger.KindPerson}

// Chain reads the blocks after one.
type Chain interface {
	Blocks(ctx context.Context, n int64, each func(b *ledger.Block) error) error
}

// Period is what is asked for. The times are in microseconds, and both belong to the period.
type Period struct {
	From, To int64
	// Silent is how long a sender sends nothing before the stretch is listed. 0 lists none.
	Silent time.Duration
}

// Book is what the ledger says of a period.
type Book struct {
	// Lists are the files by name, each with a line for an entry or for what was computed.
	Lists map[string][]byte
	// First and Last are the blocks that the package holds without a gap, and Single are the ones beside them.
	First, Last int64
	Single      map[int64]bool
	// Head is the newest block of the ledger.
	Head *ledger.Block
	// Refs are the references that the lists name.
	Refs []string
	// Devices are the devices of the senders up to the end of the period, by the id of the sender.
	Devices map[string]string
}

// quiet is since when a sender sent nothing, and the block that says so.
type quiet struct{ since, block int64 }

// heard is what came from a sender within the period.
type heard struct{ first, last, batches, records int64 }

// raised is an alert that stands.
type raised struct {
	at, block int64
	note      string
}

// reviewed is a review of everything.
type reviewed struct{ from, to, block int64 }

type reading struct {
	Period
	out     *Book
	lines   map[string]*bytes.Buffer
	refs    map[string]bool
	replay  *ingest.Replay
	quiet   map[string]quiet
	silent  map[string]bool
	heard   map[string]*heard
	alerts  map[string]raised
	reviews []reviewed
	// before is the last block before the period, and newest the last one up to its end.
	before, newest *ledger.Block
	// stated is the newest block before the period with an entry that names the state, and state and entry are what it says.
	stated       int64
	state, entry string
	opened       bool
}

func text(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }
func whole(name string, value int64) record.Member {
	return record.Field(name, record.WholeValue(value))
}

func numbers(all ...int64) record.Value {
	var out []record.Value
	for _, n := range slices.Compact(all) {
		out = append(out, record.WholeValue(n))
	}
	return record.ArrayValue(out...)
}

// Read goes over the whole ledger and gathers the period. What stood at its begin is found by following every act
// before it, so nothing but the blocks is trusted.
func Read(ctx context.Context, chain Chain, p Period) (*Book, error) {
	r := &reading{Period: p, out: &Book{Lists: map[string][]byte{}, Single: map[int64]bool{}, Devices: map[string]string{}}, lines: map[string]*bytes.Buffer{},
		refs: map[string]bool{}, replay: ingest.NewReplay(), quiet: map[string]quiet{}, silent: map[string]bool{}, heard: map[string]*heard{},
		alerts: map[string]raised{}}
	for _, name := range append(slices.Collect(maps.Values(lists)), Opening, NotSending, Other) {
		r.lines[name] = &bytes.Buffer{}
	}
	if err := chain.Blocks(ctx, 0, r.take); err != nil {
		return nil, err
	}
	if r.out.Head == nil {
		return nil, errors.New("evidence: the ledger has no block")
	}
	if err := r.close(); err != nil {
		return nil, err
	}
	for name, lines := range r.lines {
		r.out.Lists[name] = lines.Bytes()
	}
	r.out.Refs = slices.Sorted(maps.Keys(r.refs))
	return r.out, nil
}

func (r *reading) take(b *ledger.Block) error {
	r.out.Head = b
	if b.At >= r.From && !r.opened {
		if err := r.open(); err != nil {
			return err
		}
	}
	if b.At > r.To {
		return r.after(b)
	}
	if err := r.replay.Take(b); err != nil {
		return err
	}
	if b.At < r.From {
		r.before = b
	} else if b.Clock != "" {
		if err := r.computed(Coverage, "clock", numbers(b.N), text("clock", b.Clock), whole("at", b.At)); err != nil {
			return err
		}
	}
	r.newest = b
	for _, e := range b.Entries {
		if err := r.accept(b, e); err != nil {
			return err
		}
	}
	return nil
}

// after takes a block after the period. Of those the package holds the first one, and the ones with new receipt keys. A
// review that was written later can cover the period all the same.
func (r *reading) after(b *ledger.Block) error {
	if r.out.Last == 0 {
		r.out.Last = b.N
	}
	for _, e := range b.Entries {
		switch {
		case e.Kind == "epoch":
			r.out.Single[b.N] = true
		case e.Kind == ledger.KindReview && e.Known():
			from, to := wholeOf(e, "from"), wholeOf(e, "to")
			if from > r.To || to < r.From {
				continue
			}
			r.out.Single[b.N] = true
			r.reviewed(b, e)
			if err := r.show(Reviews, b, e); err != nil {
				return err
			}
		}
	}
	return nil
}

func textOf(e ledger.Entry, name string) string { out, _ := e.Value.Get(name).Text(); return out }
func wholeOf(e ledger.Entry, name string) int64 { out, _ := e.Value.Get(name).Whole(); return out }

// accept takes an entry of a block up to the end of the period.
func (r *reading) accept(b *ledger.Block, e ledger.Entry) error {
	within := b.At >= r.From
	if e.Kind == "epoch" {
		r.out.Single[b.N] = true
	}
	if e.Known() {
		device := textOf(e, "device_id")
		switch e.Kind {
		case ledger.KindSender:
			if err := r.sender(b, e, device); err != nil {
				return err
			}
		case ledger.KindSegment:
			if err := r.received(b, e, device, within); err != nil {
				return err
			}
		case ledger.KindAlert:
			if err := r.alert(b, e); err != nil {
				return err
			}
		case ledger.KindReview:
			r.reviewed(b, e)
		case ledger.KindRetention, ledger.KindWithdrawn, ledger.KindHold, ledger.KindRelease, ledger.KindChecked:
			if state := textOf(e, "state"); !within && state != "" {
				r.stated, r.state, r.entry = b.N, state, e.Hash.String()
			}
		}
	}
	if !within || slices.Contains(Left, e.Kind) {
		return nil
	}
	name := lists[e.Kind]
	if name == "" {
		name = Other
	}
	return r.show(name, b, e)
}

// show writes the line of an entry: where it stands, its hash and its members.
func (r *reading) show(name string, b *ledger.Block, e ledger.Entry) error {
	head := []record.Member{whole("block", b.N), text("entry_hash", e.Hash.String())}
	if !e.Known() {
		// It may have members of any name, those of the line too.
		return r.line(name, append(head, record.Field("entry", e.Value)))
	}
	return r.line(name, append(head, e.Value.Members()...))
}

// computed writes a line that is no entry, with the blocks that it was computed from. Each of them is in the package.
func (r *reading) computed(name, of string, blocks record.Value, members ...record.Member) error {
	for _, n := range blocks.Items() {
		at, _ := n.Whole()
		r.out.Single[at] = true
	}
	return r.line(name, append([]record.Member{record.Field("computed", record.BoolValue(true)), text("of", of), record.Field("blocks", blocks)}, members...))
}

func (r *reading) line(name string, members []record.Member) error {
	v := record.ObjectValue(members...)
	r.name(v)
	line, err := v.Canonical()
	if err != nil {
		return err
	}
	r.lines[name].Write(append(line, '\n'))
	return nil
}

// name keeps every reference in a value.
func (r *reading) name(v record.Value) {
	if t, ok := v.Text(); ok && ids.Valid(t, "vp") {
		r.refs[t] = true
	}
	for _, m := range v.Members() {
		r.name(m.Value)
	}
	for _, one := range v.Items() {
		r.name(one)
	}
}

// open writes what stood when the period began.
func (r *reading) open() error {
	r.opened = true
	if r.before == nil {
		r.out.First = 1
		return nil
	}
	senders, digest, err := r.replay.Listed()
	if err != nil {
		return err
	}
	if digest != r.before.Senders {
		return errors.New("evidence: a header names other senders than the entries give")
	}
	r.out.First = r.before.N
	members := []record.Member{whole("senders_block", r.before.N), text("senders", digest.String())}
	classes, holds, state := r.replay.Rules()
	if r.stated != 0 {
		if state != r.state {
			return errors.New("evidence: an entry names another state than the entries give")
		}
		r.out.First = min(r.out.First, r.stated)
		members = append(members, whole("state_block", r.stated), text("state_entry_hash", r.entry), text("state", state))
	}
	if err := r.computed(Opening, "opening", numbers(slices.Sorted(slices.Values([]int64{r.out.First, r.before.N}))...), members...); err != nil {
		return err
	}
	for _, part := range []struct {
		of    string
		block int64
		list  []record.Value
	}{{"class", r.stated, classes}, {"hold", r.stated, holds}, {"sender", r.before.N, senders}} {
		for _, v := range part.list {
			if err := r.computed(Opening, part.of, numbers(part.block), record.Field("is", v)); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *reading) sender(b *ledger.Block, e ledger.Entry, device string) error {
	switch textOf(e, "act") {
	case "approved":
		r.quiet[device] = quiet{b.At, b.N}
	case "retired":
		err := r.spoke(device, b, true)
		delete(r.quiet, device)
		return err
	}
	return nil
}

func (r *reading) received(b *ledger.Block, e ledger.Entry, device string, within bool) error {
	if err := r.spoke(device, b, true); err != nil {
		return err
	}
	if within {
		h := r.heard[device]
		if h == nil {
			h = &heard{first: b.N}
			r.heard[device] = h
		}
		h.last = b.N
		h.batches++
		h.records += wholeOf(e, "last") - wholeOf(e, "first") + 1
	}
	return nil
}

// spoke ends the silence of a sender at a block, and lists it when it was long and touches the period. Without ended the
// silence goes on.
func (r *reading) spoke(device string, b *ledger.Block, ended bool) error {
	q, ok := r.quiet[device]
	if !ok {
		return nil
	}
	end := b.At
	if !ended {
		end = min(r.To, max(r.out.Head.At, b.At))
	}
	r.quiet[device] = quiet{b.At, b.N}
	if r.Silent <= 0 || end < r.From || end-q.since < r.Silent.Microseconds() {
		return nil
	}
	r.silent[device] = true
	return r.computed(Coverage, "silent", numbers(q.block, b.N), text("device_id", device), whole("from", q.since), whole("to", end),
		record.Field("ended", record.BoolValue(ended)), whole("days", int64(r.Silent/(24*time.Hour))))
}

func (r *reading) alert(b *ledger.Block, e ledger.Entry) error {
	key := textOf(e, "key")
	is, stands := r.alerts[key]
	switch {
	case textOf(e, "state") == ledger.AlertRaised:
		r.alerts[key] = raised{at: b.At, block: b.N}
	case textOf(e, "state") == ledger.AlertCleared && stands:
		delete(r.alerts, key)
		if b.At >= r.From {
			return r.stood(key, is, b)
		}
	case textOf(e, "note") != "" && stands:
		is.note = textOf(e, "note")
		r.alerts[key] = is
	}
	return nil
}

// stood lists an alert with its begin and its end. Without a block of its end it stands.
func (r *reading) stood(key string, is raised, end *ledger.Block) error {
	members, blocks := []record.Member{text("key", key), whole("from", is.at)}, numbers(is.block)
	if end != nil {
		members, blocks = append(members, whole("to", end.At)), numbers(is.block, end.N)
	}
	if is.note != "" {
		members = append(members, text("note", is.note))
	}
	return r.computed(Failures, "alert", blocks, members...)
}

func (r *reading) reviewed(b *ledger.Block, e ledger.Entry) {
	if textOf(e, "scope") == domain.ReviewTenant {
		r.reviews = append(r.reviews, reviewed{wholeOf(e, "from"), wholeOf(e, "to"), b.N})
	}
}

// close writes what only the end of the period shows.
func (r *reading) close() error {
	if !r.opened {
		if err := r.open(); err != nil {
			return err
		}
	}
	if r.out.Last == 0 {
		r.out.Last = r.out.Head.N
	}
	if r.newest != nil {
		for _, device := range slices.Sorted(maps.Keys(r.quiet)) {
			if err := r.spoke(device, r.newest, false); err != nil {
				return err
			}
		}
	}
	for _, is := range r.replay.Senders() {
		of := []record.Member{text("sender", is.ID), text("device_id", is.DeviceID)}
		r.out.Devices[is.ID] = is.DeviceID
		h := r.heard[is.DeviceID]
		if h == nil {
			h = &heard{}
		}
		blocks := numbers()
		if h.batches > 0 {
			blocks = numbers(h.first, h.last)
		}
		if err := r.computed(Coverage, "receipts", blocks, append(slices.Clone(of), whole("batches", h.batches), whole("records", h.records))...); err != nil {
			return err
		}
		why := ""
		switch {
		case is.State == domain.SenderPending || is.State == domain.SenderRetired:
			why = is.State
		case r.silent[is.DeviceID]:
			why = "silent"
		default:
			continue
		}
		if err := r.computed(NotSending, "sender", numbers(r.newest.N), append(of, text("why", why))...); err != nil {
			return err
		}
	}
	for _, key := range slices.Sorted(maps.Keys(r.alerts)) {
		if err := r.stood(key, r.alerts[key], nil); err != nil {
			return err
		}
	}
	return r.gaps()
}

// gaps lists the stretches of the period that no review of everything covers.
func (r *reading) gaps() error {
	slices.SortFunc(r.reviews, func(a, b reviewed) int { return int(a.from - b.from) })
	var covered [][2]int64
	var blocks []int64
	for _, is := range r.reviews {
		if is.to >= r.From && is.from <= r.To {
			covered, blocks = append(covered, [2]int64{is.from, is.to}), append(blocks, is.block)
		}
	}
	slices.Sort(blocks)
	for _, gap := range domain.Uncovered(covered, r.From, min(r.To, r.out.Head.At)) {
		if err := r.computed(Reviews, "gap", numbers(blocks...), text("scope", domain.ReviewTenant), whole("from", gap[0]), whole("to", gap[1])); err != nil {
			return err
		}
	}
	return nil
}
