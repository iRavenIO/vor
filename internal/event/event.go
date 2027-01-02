// Package event knows the events of the schema odin-event/v1 whose members count for a judgement later. Each has one form,
// whatever the act was for: names, ids, numbers, digests and words from closed lists, and never content.
//
// A member that the form does not name is no fault: it is hashed with the record, counted and reported. A member that the
// form names, with something else in it, is one.
package event

import (
	"fmt"
	"regexp"

	"github.com/iRavenIO/aviary/go/record"
)

// form is what one member of an event has to be.
type form struct {
	name string
	// need says that the member must be there.
	need bool
	// is looks at the value. Nil: the value is an object of the forms in, or with most a list of at most so many of them.
	is   func(v record.Value) bool
	in   []form
	most int
}

// Numbers gives the number of the form of each event, as forms.txt lists it.
func Numbers() map[string]int {
	return map[string]int{"event." + Act: 1, "event." + RunStarted: 1, "event." + RunEnded: 1}
}

// forms are the members of attrs, by the action of the event.
var forms = map[string][]form{Act: actForm, RunStarted: startForm, RunEnded: endForm}

var (
	// A name is an id or a name that a service gave. It has no space and no @, so that no sentence and no address fits.
	nameForm = regexp.MustCompile(`^[A-Za-z0-9_#][A-Za-z0-9._:/#+~-]{0,199}$`)
	wordForm = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)
	// An action is dotted, as the action of an event is.
	actionForm = regexp.MustCompile(`^[a-z0-9_-]+(\.[a-z0-9_-]+)*$`)
)

func matches(form *regexp.Regexp) func(record.Value) bool {
	return func(v record.Value) bool { t, ok := v.Text(); return ok && form.MatchString(t) }
}

var name, word = matches(nameForm), matches(wordForm)

func action(v record.Value) bool {
	t, ok := v.Text()
	return ok && len(t) <= 64 && actionForm.MatchString(t)
}

func digest(v record.Value) bool {
	t, _ := v.Text()
	_, ok := record.ParseHash(t)
	return ok
}

// count is a number from 0 that fits into 32 bits.
func count(v record.Value) bool { n, ok := v.Whole(); return ok && n >= 0 && n < 1<<32 }

func flag(v record.Value) bool { _, ok := v.Bool(); return ok }

func oneOf(words ...string) func(record.Value) bool {
	return func(v record.Value) bool {
		t, ok := v.Text()
		for _, w := range words {
			if ok && t == w {
				return true
			}
		}
		return false
	}
}

// walk holds an object against its forms. It gives the path of the first member that is missing or something else, or "",
// and how many members no form names.
func walk(v record.Value, all []form, path string) (wrong string, unknown int) {
	if v.Kind() != record.Object {
		return path, 0
	}
	known := 0
	for _, f := range all {
		at, is := path+"."+f.name, v.Get(f.name)
		if is.Kind() == record.Absent {
			if f.need {
				return at, unknown
			}
			continue
		}
		known++
		switch {
		case f.is != nil:
			if !f.is(is) {
				return at, unknown
			}
		case f.most > 0:
			if is.Kind() != record.Array || len(is.Items()) > f.most {
				return at, unknown
			}
			for i, one := range is.Items() {
				wrong, more := walk(one, f.in, fmt.Sprintf("%s[%d]", at, i))
				if unknown += more; wrong != "" {
					return wrong, unknown
				}
			}
		default:
			wrong, more := walk(is, f.in, at)
			if unknown += more; wrong != "" {
				return wrong, unknown
			}
		}
	}
	return "", unknown + len(v.Members()) - known
}

// Check looks at the members of an event. It gives the path of the first one that is missing or is not what its form says,
// or "", and how many members the form does not name. An action without a form has neither.
func Check(action string, attrs record.Value) (wrong string, unknown int) {
	all, ok := forms[action]
	if !ok {
		return "", 0
	}
	if wrong, unknown = walk(attrs, all, "attrs"); wrong == "" && action == Act {
		wrong = refusedBy(attrs)
	}
	return wrong, unknown
}

// CheckRecord is Check for the bytes of a record of a service.
func CheckRecord(line []byte) (wrong string, unknown int) {
	r, err := record.Read(line)
	if err != nil {
		return "", 0
	}
	action, _ := r.Get("action").Text()
	return Check(action, r.Get("attrs"))
}

func text(v record.Value, path ...string) string {
	for _, p := range path {
		v = v.Get(p)
	}
	t, _ := v.Text()
	return t
}

func whole(v record.Value, path ...string) int64 {
	for _, p := range path {
		v = v.Get(p)
	}
	n, _ := v.Whole()
	return n
}
