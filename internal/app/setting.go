package app

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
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

// entered knows the value that the ledger has for each setting of ledger.Settings. The ledger asks it about every entry
// "setting", so that of several copies that see a change one enters it.
type entered struct {
	rows enteredRows
	// first gives the value that the ledger has for a setting without an entry: its default.
	first func(name string) int64

	mu     sync.Mutex
	loaded bool
	values map[string]domain.Entered
	// heard is who changed a setting last, as far as this copy was told.
	heard map[string]queue.Actor
}

func newEntered(rows enteredRows, first func(name string) int64) *entered {
	return &entered{rows: rows, first: first, values: map[string]domain.Entered{}, heard: map[string]queue.Actor{}}
}

// change reads an entry "setting" of the known form.
func change(e ledger.Entry) (name string, before, after int64, ok bool) {
	if e.Kind != ledger.KindSetting || !e.Known() {
		return "", 0, 0, false
	}
	name, _ = e.Value.Get("name").Text()
	before, _ = e.Value.Get("old").Whole()
	after, _ = e.Value.Get("new").Whole()
	return name, before, after, true
}

// Seen takes up the entries "setting" of a block. The rows hold what every block up to the mark said, and the ledger
// gives every block from the mark on, so nothing is left out.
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
	for _, entry := range b.Entries {
		name, _, after, ok := change(entry)
		if !ok || b.N <= e.values[name].Block {
			continue
		}
		is := domain.Entered{Value: after, Block: b.N}
		if err := e.rows.Enter(ctx, name, is); err != nil {
			return err
		}
		e.values[name] = is
	}
	return nil
}

func (e *entered) valueOf(name string) int64 {
	if is, ok := e.values[name]; ok {
		return is.Value
	}
	return e.first(name)
}

// Judge lets an entry "setting" through when it begins at the value that the ledger has, and changes it.
func (e *entered) Judge(calls [][]ledger.Entry) []error {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]error, len(calls))
	now := map[string]int64{}
	for i, call := range calls {
		next := map[string]int64{}
		for _, entry := range call {
			if entry.Kind != ledger.KindSetting {
				continue
			}
			name, before, after, ok := change(entry)
			has, changed := now[name]
			if !changed {
				has = e.valueOf(name)
			}
			if is, again := next[name]; again {
				has = is
			}
			if !ok || !e.loaded || before != has || after == before {
				out[i] = errNotEntered
				break
			}
			next[name] = after
		}
		if out[i] == nil {
			for name, value := range next {
				now[name] = value
			}
		}
	}
	return out
}

// value gives what the ledger has for a setting, and false before the first block was seen.
func (e *entered) value(name string) (int64, bool) {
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
	// current gives the value of a setting now.
	current func(name string) int64
	append  func(ctx context.Context, entries ...record.Value) (*ledger.Receipt, error)
	people  interface {
		Append(ctx context.Context, people []persons.Person, entries func(refs []string) ([]record.Value, error)) (*ledger.Receipt, error)
	}
}

func settingEntry(name string, before, after int64, by record.Value) record.Value {
	text := func(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }
	return record.ObjectValue(text("kind", ledger.KindSetting), text("name", name), record.Field("old", record.WholeValue(before)),
		record.Field("new", record.WholeValue(after)), record.Field("by", by))
}

// enter writes an entry for each setting of the list whose value is not the one that the ledger has. It is called at the
// start, after each change and each minute, so a change that was made while no copy ran is entered too. Who made it is
// known only when this copy heard Odin tell of it: otherwise the entry says "system".
func (w entering) enter(ctx context.Context) {
	text := func(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }
	for _, name := range ledger.Settings {
		for range enterTries {
			if err := w.follow(ctx); err != nil {
				break
			}
			before, ok := w.entered.value(name)
			after := w.current(name)
			if !ok {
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
