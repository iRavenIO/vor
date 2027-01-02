package app

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/settings"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/persons"
)

const (
	// settingChanged is the subject on which Odin tells of a changed setting. Its envelope names who changed it.
	settingChanged = "odin.odin.setting.changed"
	// enterEvery is how often a change that could not be entered is tried again.
	enterEvery = time.Minute
	// enterTries is how often a change is judged again after another copy was first.
	enterTries = 5
)

var errNotEntered = errors.New("the value of the setting is not the one that the ledger has")

// enteredRows keep what the ledger has of each setting. *store.Settings is one.
type enteredRows interface {
	Entered(ctx context.Context) (map[string]domain.Entered, error)
	Enter(ctx context.Context, name string, e domain.Entered) error
}

// entered knows what the ledger says last of each setting of ledger.Settings, of the version that writes and of each alert.
// It knows the newest check too. The ledger asks it about every such entry, so that of several copies that see a change one enters it.
type entered struct {
	rows enteredRows
	// first gives the value that the ledger has for a setting without an entry: its default.
	first func(name string) string

	mu     sync.Mutex
	loaded bool
	// last is the number of the newest block that was seen.
	last   int64
	values map[string]domain.Entered
	// heard is who changed a setting last, as far as this copy was told.
	heard map[string]queue.Actor
}

func newEntered(rows enteredRows, first func(name string) string) *entered {
	return &entered{rows: rows, first: first, values: map[string]domain.Entered{}, heard: map[string]queue.Actor{}}
}

// writerName and alertName are the names under which the newest entry of a writer and of an alert is kept.
const writerName = "writer"

func alertName(key string) string { return "alert " + key }

// changed is what an entry says of a setting, of the version that writes or of an alert. before is empty where the entry
// does not say what was there before it.
type changed struct{ name, before, after string }

// change reads an entry that entered keeps. of is false for every other entry, and ok for one that is not in its form.
func change(e ledger.Entry) (is changed, of, ok bool) {
	text := func(name string) string { t, _ := e.Value.Get(name).Text(); return t }
	switch {
	case e.Kind == ledger.KindSetting:
		is = changed{text("name"), settingText(e.Value.Get("old")), settingText(e.Value.Get("new"))}
	case e.Kind == ledger.KindWriter:
		is = changed{name: writerName, after: text("version")}
	case e.Kind == ledger.KindAlert && text("state") != "":
		is = changed{name: alertName(text("key")), after: text("state")}
	case e.Kind == ledger.KindChecked:
		through, _ := e.Value.Get("through").Whole()
		faults, _ := e.Value.Get("faults").Whole()
		is = changed{name: domain.CheckedName, after: checkedText(through, faults)}
	default:
		return changed{}, false, false
	}
	return is, true, e.Known()
}

// settingText gives the value of a setting in an entry as it is kept, and settingMember turns it back.
func settingText(v record.Value) string {
	if n, ok := v.Whole(); ok {
		return strconv.FormatInt(n, 10)
	}
	text, _ := v.Text()
	return text
}

func settingMember(name, value string) record.Member {
	if n, err := strconv.ParseInt(value, 10, 64); err == nil {
		return record.Field(name, record.WholeValue(n))
	}
	return record.Field(name, record.TextValue(value))
}

// written gives a setting as the ledger says it: a number as it is, yes as 1 and no as 0, and the hash of a text or a list.
func written(value any) string {
	switch is := value.(type) {
	case int:
		return strconv.Itoa(is)
	case int64:
		return strconv.FormatInt(is, 10)
	case bool:
		if is {
			return "1"
		}
		return "0"
	case string:
		return record.HashOf([]byte(is)).String()
	case []string:
		// Never nil, so that a list that was emptied is the same as one that was never filled.
		list, _ := json.Marshal(append([]string{}, is...))
		return record.HashOf(list).String()
	}
	return "0"
}

// settingNow gives a setting as the ledger says it. Of a secret the ledger only says whether there is one. False: it cannot be
// read now.
func settingNow(ctx context.Context, set *settings.Set, name string) (string, bool) {
	switch set.Defs()[name].Type {
	case "number":
		return written(set.Int(name)), true
	case "bool":
		return written(set.Bool(name)), true
	case "text":
		return written(set.Text(name)), true
	case "list":
		return written(set.List(name)), true
	case "secret":
		value, err := set.Secret(ctx, name)
		clear(value)
		return written(err == nil), err == nil || errors.Is(err, settings.ErrNotSet)
	}
	return "", false
}

// Seen takes up what a block says of settings, writers and alerts. The rows hold what every block up to the mark said, and
// the ledger gives every block from the mark on, so nothing is left out.
func (e *entered) Seen(ctx context.Context, b *ledger.Block) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.loaded {
		rows, err := e.rows.Entered(ctx)
		if err != nil {
			return err
		}
		e.values, e.loaded = rows, true
	}
	// Of two entries in one block the later one counts.
	last := map[string]string{}
	for _, entry := range b.Entries {
		if is, _, ok := change(entry); ok && b.N > e.values[is.name].Block {
			last[is.name] = is.after
		}
	}
	for name, value := range last {
		is := domain.Entered{Value: value, Block: b.N}
		if err := e.rows.Enter(ctx, name, is); err != nil {
			return err
		}
		e.values[name] = is
	}
	e.last = max(e.last, b.N)
	return nil
}

// newest gives the number of the newest block that was seen.
func (e *entered) newest() int64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.last
}

func (e *entered) valueOf(name string) string {
	if is, ok := e.values[name]; ok {
		return is.Value
	}
	switch {
	case name == writerName || name == domain.CheckedName:
		return ""
	case strings.HasPrefix(name, alertName("")):
		return ledger.AlertCleared
	}
	return e.first(name)
}

// Judge lets an entry through when it changes what the ledger says. One of a setting must also begin at that value.
func (e *entered) Judge(calls [][]ledger.Entry) []error {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]error, len(calls))
	now := map[string]string{}
	for i, call := range calls {
		next := map[string]string{}
		for _, entry := range call {
			is, of, ok := change(entry)
			if !of {
				continue
			}
			has, seen := now[is.name]
			if !seen {
				has = e.valueOf(is.name)
			}
			if value, again := next[is.name]; again {
				has = value
			}
			if !ok || !e.loaded || (is.before != "" && is.before != has) || is.after == has {
				out[i] = errNotEntered
				break
			}
			next[is.name] = is.after
		}
		if out[i] == nil {
			for name, value := range next {
				now[name] = value
			}
		}
	}
	return out
}

// value gives what the ledger says last under a name, and false before the first block was seen.
func (e *entered) value(name string) (string, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.valueOf(name), e.loaded
}

// hear notes who changed a setting of the list.
func (e *entered) hear(m queue.Message) {
	var told struct {
		Name string `json:"name"`
	}
	if json.Unmarshal(m.Data, &told) != nil || !slices.Contains(ledger.Settings, told.Name) || m.Actor == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.heard[told.Name] = *m.Actor
}

func (e *entered) who(name string) (queue.Actor, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	by, ok := e.heard[name]
	return by, ok
}

func (e *entered) forget(name string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.heard, name)
}

// entering is what the entering of changes needs.
type entering struct {
	entered *entered
	// follow answers when every block of the ledger was seen.
	follow func(ctx context.Context) error
	// names are the settings to look at, and current gives the value of one now as the ledger says it, or false.
	names   []string
	current func(ctx context.Context, name string) (string, bool)
	append  func(ctx context.Context, entries ...record.Value) (*ledger.Receipt, error)
	people  interface {
		Append(ctx context.Context, people []persons.Person, entries func(refs []string) ([]record.Value, error)) (*ledger.Receipt, error)
	}
}

func settingEntry(name string, before, after string, by record.Value) record.Value {
	text := func(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }
	return record.ObjectValue(text("kind", ledger.KindSetting), text("name", name), settingMember("old", before),
		settingMember("new", after), record.Field("by", by))
}

// enter writes an entry for each setting of the list whose value is not the one that the ledger has. It is called at the
// start, after each change and each minute, so a change that was made while no copy ran is entered too. Who made it is
// known only when this copy heard Odin tell of it: otherwise the entry says "system".
func (w entering) enter(ctx context.Context) {
	text := func(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }
	if w.follow(ctx) != nil {
		return
	}
	for _, name := range w.names {
		for range enterTries {
			before, loaded := w.entered.value(name)
			after, ok := w.current(ctx, name)
			if !loaded || !ok {
				break
			}
			if after == before {
				w.entered.forget(name)
				break
			}
			var err error
			if by, told := w.entered.who(name); told && by.Kind == string(credential.User) && by.ID != "" {
				_, err = w.people.Append(ctx, []persons.Person{{ID: by.ID, Kind: persons.KindPerson}}, func(refs []string) ([]record.Value, error) {
					return []record.Value{settingEntry(name, before, after, record.ObjectValue(text("kind", persons.KindPerson), text("ref", refs[0])))}, nil
				})
			} else {
				_, err = w.append(ctx, settingEntry(name, before, after, record.ObjectValue(text("kind", "system"))))
			}
			if err == nil {
				logx.Event(ctx, "setting.entered")
				w.entered.forget(name)
				break
			}
			if !errors.Is(err, ledger.ErrDropped) {
				if ctx.Err() == nil {
					logx.Event(ctx, "setting.not_entered", logx.ErrorKind("ledger"))
				}
				break
			}
			// Another copy entered it, or the value changed again: look once more.
			if w.follow(ctx) != nil {
				return
			}
		}
	}
}

// run enters changes until ctx ends. kick asks for a look at once.
func (w entering) run(ctx context.Context, kick <-chan struct{}) {
	tick := time.NewTicker(enterEvery)
	defer tick.Stop()
	for {
		w.enter(ctx)
		select {
		case <-ctx.Done():
			return
		case <-kick:
		case <-tick.C:
		}
	}
}
