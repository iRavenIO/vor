package ledger

import (
	"encoding/base64"
	"regexp"
	"slices"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/ids"
)

// form is the type of a member. No form takes a text that a person typed: what is in the ledger can never be taken out.
type form interface {
	fits(v record.Value) bool
}

type (
	// words is a closed list of words.
	words []string
	// whole is a whole number, 0 or more.
	whole struct{}
	// hashed is "sha384:" and 96 hex characters.
	hashed struct{}
	// encoded is base64 of a key, a signed statement or a token. It cannot tell what the bytes are: who gives a member
	// this form answers for that.
	encoded struct{}
	// list is a list of one form.
	list struct{ of form }
	// object has exactly these members, but for the ones that may be absent.
	object map[string]member
)

type member struct {
	form
	optional bool
}

// leastEncoded is the shortest thing that is given in base64. A short word can look like base64.
const leastEncoded = 32

func (w words) fits(v record.Value) bool {
	text, ok := v.Text()
	return ok && slices.Contains(w, text)
}

func (whole) fits(v record.Value) bool {
	n, ok := v.Whole()
	return ok && n >= 0
}

func (hashed) fits(v record.Value) bool {
	text, _ := v.Text()
	_, ok := record.ParseHash(text)
	return ok
}

func (encoded) fits(v record.Value) bool {
	text, _ := v.Text()
	b, err := base64.StdEncoding.DecodeString(text)
	return err == nil && len(b) >= leastEncoded && base64.StdEncoding.EncodeToString(b) == text
}

func (l list) fits(v record.Value) bool {
	return v.Kind() == record.Array && !slices.ContainsFunc(v.Items(), func(i record.Value) bool { return !l.of.fits(i) })
}

func (o object) fits(v record.Value) bool {
	if v.Kind() != record.Object {
		return false
	}
	there := map[string]bool{}
	for _, m := range v.Members() {
		if known, ok := o[m.Name]; !ok || !known.fits(m.Value) {
			return false
		}
		there[m.Name] = true
	}
	for name, m := range o {
		if !m.optional && !there[name] {
			return false
		}
	}
	return true
}

// device is the id that a device made for itself: a UUID in lower case.
type device struct{}

var deviceForm = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

func (device) fits(v record.Value) bool {
	text, ok := v.Text()
	return ok && deviceForm.MatchString(text)
}

// id is an id made by a machine, or a reference: the prefix that the member expects, and a ULID.
type id string

func (p id) fits(v record.Value) bool {
	text, ok := v.Text()
	return ok && ids.Valid(text, string(p))
}

// actor is who did something: a person or a key by its reference, and the person that a key acted for; or Vör itself.
var actor = object{
	"kind": {form: words{"person", "key", "system"}},
	"ref":  {form: id("vp"), optional: true},
	"for":  {form: id("vp"), optional: true},
}

// publicKeys are public keys in full, each with its digest.
var publicKeys = list{object{
	"alg":        {form: words{record.AlgMLDSA87, record.AlgECDSAP384}},
	"key_id":     {form: hashed{}},
	"public_key": {form: encoded{}},
}}

// kinds are the entries that this version writes, each with the form of every member.
var kinds = map[string]object{
	kindEpoch: {
		"kind":     {form: words{kindEpoch}},
		"reason":   {form: words{"first"}},
		"from":     {form: whole{}},
		"previous": {form: list{hashed{}}},
		"keys":     {form: publicKeys},
	},
	kindIdle: {"kind": {form: words{kindIdle}}},
	KindPerson: {
		"kind":   {form: words{KindPerson}},
		"ref":    {form: id("vp")},
		"commit": {form: hashed{}},
	},
	// Which members an act has is for package ingest to ask.
	KindSender: {
		"kind":      {form: words{KindSender}},
		"act":       {form: words{"enrolled", "approved", "retired", "linked"}},
		"id":        {form: id("snd")},
		"device_id": {form: device{}},
		"by":        {form: actor},
		"owner":     {form: id("vp"), optional: true},
		"sort":      {form: words{"device", "core", "service", "collector"}, optional: true},
		"keys":      {form: publicKeys, optional: true},
		// The statement has no member but those that package domain takes.
		"statement": {form: encoded{}, optional: true},
		// No other class can be made yet.
		"class":    {form: words{"default"}, optional: true},
		"previous": {form: id("snd"), optional: true},
		"said":     {form: hashed{}, optional: true},
		"note":     {form: id("vnt"), optional: true},
	},
}

// reserved are the kinds that have a meaning in the form and that this version does not write yet.
var reserved = []string{"retention", "hold", "release", "clock", "timestamp", "access", "review", "alert", "setting",
	"writer", "copy", "witness", "tree", "renewal", "repaired"}
