package ingest

import (
	"encoding/base64"
	"errors"
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
)

// The acts of a sender entry.
const (
	actEnrolled = "enrolled"
	actApproved = "approved"
	actRetired  = "retired"
	actLinked   = "linked"
	actClassed  = "classed"
	// actForked says that a stream of the sender showed a second history. The entry fork beside it says which.
	actForked = "forked"
	// actKeysChanged gives the sender other keys from the block of the entry on.
	actKeysChanged = "keys-changed"
)

var (
	errThere = errors.New("there is such a sender")
	errMoved = errors.New("the act does not fit the state of the sender")
	errForm  = errors.New("the entry lacks what its act needs")
)

// classForm is the name of a retention class.
var classForm = regexp.MustCompile(`^[a-z0-9-]{1,32}$`)

// state is every sender after a block. A state that was given out is not changed: an act makes a new one.
type state struct {
	senders map[string]domain.Sender // by id
	devices map[string]string        // the id, by device id
}

func newState() state { return state{map[string]domain.Sender{}, map[string]string{}} }

func (s state) clone() state { return state{maps.Clone(s.senders), maps.Clone(s.devices)} }

func (s state) device(id string) (domain.Sender, bool) {
	is, ok := s.senders[s.devices[id]]
	return is, ok
}

// stateOf takes rows for a state, and gives false for rows that no ledger can have given.
func stateOf(rows []domain.Sender) (state, bool) {
	s := newState()
	for _, r := range rows {
		_, twice := s.devices[r.DeviceID]
		if twice || !goodPairs(r) {
			return newState(), false
		}
		s.senders[r.ID], s.devices[r.DeviceID] = r, r.ID
	}
	return s, true
}

// goodPairs is true when the pairs of a sender follow each other from its enrolment on, without a key that comes twice.
func goodPairs(is domain.Sender) bool {
	if len(is.Past)%2 != 0 {
		return false
	}
	from, seen := is.Block, map[string]bool{}
	pairs := is.Pairs()
	for i, pair := range pairs {
		if !domain.GoodKeys(pair) || pair[0].From != from || pair[1].From != from || pair[0].Until != pair[1].Until ||
			(pair[0].Until == 0) != (i == len(pairs)-1) || (pair[0].Until != 0 && pair[0].Until <= from) {
			return false
		}
		for _, k := range pair {
			if seen[k.ID] {
				return false
			}
			seen[k.ID] = true
		}
		from = pair[0].Until
	}
	return true
}

// digest is the member "senders" of a header: the hash of the canonical list of all senders, sorted by device id. It
// covers all that the tables hold of a sender, so that a changed row is seen before it is used.
func (s state) digest() (record.Hash, error) {
	line, err := record.ArrayValue(s.list()...).Canonical()
	if err != nil {
		return record.Hash{}, err
	}
	return record.HashOf(line), nil
}

// list gives every sender as the digest takes it, by device id.
func (s state) list() []record.Value {
	var list []record.Value
	for _, device := range slices.Sorted(maps.Keys(s.devices)) {
		is := s.senders[s.devices[device]]
		text := func(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }
		var keys []record.Value
		for _, id := range slices.Sorted(slices.Values(is.KeyIDs())) {
			keys = append(keys, record.TextValue(id))
		}
		members := []record.Member{text("device_id", device), text("id", is.ID), text("owner", is.Owner), text("sort", is.Sort),
			text("state", is.State), record.Field("key_ids", record.ArrayValue(keys...)), record.Field("block", record.WholeValue(is.Block))}
		if is.Class != "" {
			members = append(members, text("class", is.Class))
		}
		if is.Next != "" {
			members = append(members, text("next", is.Next), record.Field("next_from", record.WholeValue(is.NextFrom)))
		}
		if is.Previous != "" {
			members = append(members, text("previous", is.Previous))
		}
		if len(is.Past) > 0 {
			var past []record.Value
			for _, k := range slices.SortedFunc(slices.Values(is.Past), func(a, b domain.SenderKey) int { return strings.Compare(a.ID, b.ID) }) {
				past = append(past, record.ObjectValue(text("key_id", k.ID), record.Field("until", record.WholeValue(k.Until))))
			}
			members = append(members, record.Field("past", record.ArrayValue(past...)))
		}
		list = append(list, record.ObjectValue(members...))
	}
	return list
}

// fold does what an entry of block n says. The one rule serves the judge of new entries and the reader of old ones, so
// that both come to the same state. After an error the state is as it was. It gives the id of the sender.
func (s state) fold(e ledger.Entry, n int64) (string, error) {
	text := func(name string) string { t, _ := e.Value.Get(name).Text(); return t }
	id, device, act := text("id"), text("device_id"), text("act")
	if !ids.Valid(id, "snd") || !domain.IsDeviceID(device) {
		return "", errForm
	}
	is, known := s.senders[id]
	if act == actEnrolled {
		if _, there := s.devices[device]; there || known {
			return "", errThere
		}
		keys, ok := domain.KeysOf(e.Value.Get("keys"))
		is = domain.Sender{ID: id, DeviceID: device, Owner: text("owner"), Sort: text("sort"), State: domain.SenderPending, Block: n}
		if !ok || !ids.Valid(is.Owner, "vp") || !slices.Contains(domain.SenderSorts, is.Sort) || text("statement") == "" {
			return "", errForm
		}
		for i := range keys {
			keys[i].From = n
		}
		is.Keys = keys
		s.senders[id], s.devices[device] = is, id
		return id, nil
	}
	if !known || is.DeviceID != device || is.State == domain.SenderRetired {
		return "", errMoved
	}
	switch act {
	case actApproved, actClassed:
		if !classForm.MatchString(text("class")) {
			return "", errForm
		}
		if (act == actApproved) != (is.State == domain.SenderPending) {
			return "", errMoved
		}
		from, moved := e.Value.Get("from").Whole()
		switch {
		case act == actApproved:
			is.State, is.Class = domain.SenderActive, text("class")
		case moved:
			if from <= is.NextFrom {
				return "", errForm
			}
			// A move comes only after the one before it counts.
			if is.Next != "" {
				is.Class = is.Next
			}
			is.Next, is.NextFrom = text("class"), from
		default:
			if is.Next == "" || text("class") != is.Class {
				return "", errMoved
			}
			is.Next, is.NextFrom = "", 0
		}
	case actRetired:
		if _, ok := record.ParseHash(text("said")); !ok {
			return "", errForm
		}
		is.State = domain.SenderRetired
	case actForked:
		if is.State != domain.SenderActive {
			return "", errMoved
		}
		is.State = domain.SenderForked
	case actKeysChanged:
		if is.State != domain.SenderActive && is.State != domain.SenderForked {
			return "", errMoved
		}
		signed, err := base64.StdEncoding.DecodeString(text("statement"))
		if err != nil {
			return "", errForm
		}
		keys, ok := domain.KeysOf(e.Value.Get("keys"))
		st, err := domain.ReadKeyChange(signed, is.Keys)
		if !ok || err != nil || st.DeviceID != device || !slices.Equal(st.KeyIDs(), domain.Sender{Keys: keys}.KeyIDs()) ||
			slices.ContainsFunc(is.Past, func(k domain.SenderKey) bool { return slices.Contains(st.KeyIDs(), k.ID) }) {
			return "", errMoved
		}
		past := slices.Clone(is.AllKeys())
		for i := range past {
			if past[i].Until == 0 {
				past[i].Until = n
			}
		}
		for i := range keys {
			keys[i].From = n
		}
		is.Past, is.Keys = past, keys
	case actLinked:
		// Only an older one can be linked, so that no chain of links comes back to where it began.
		older, ok := s.senders[text("previous")]
		if !ok || older.Block >= is.Block || is.Previous != "" {
			return "", errMoved
		}
		is.Previous = older.ID
	default:
		return "", errForm
	}
	s.senders[id] = is
	return id, nil
}

// sorted gives the senders with these ids, or all, by id.
func (s state) sorted(only map[string]bool) []domain.Sender {
	var out []domain.Sender
	for id, is := range s.senders {
		if only == nil || only[id] {
			out = append(out, is)
		}
	}
	slices.SortFunc(out, func(a, b domain.Sender) int { return strings.Compare(a.ID, b.ID) })
	return out
}
