package ledger

import (
	"encoding/base64"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
)

// typed are texts as a person types them.
var typed = []string{"Anna", "anna", "Anna Smith", "anna@example.com", "She left the company.", "10 Main Street", "Åsa", "",
	"because", "sha384:unknown", "vp_Anna", strings.Repeat("and then ", 30),
	"not_AnnaSmithLeftBecauseOfIlln", "anna_AnnaSmithLeftBecauseOfIlln", "vp_annasmithleftbecauseofilln"}

// noText fails when a form takes free text. A form that it does not know fails too, so that a new one is looked at here.
func noText(t *testing.T, at string, f form) {
	t.Helper()
	switch f := f.(type) {
	case words:
		require.NotEmpty(t, f, at)
		for _, w := range f {
			// A dot is for the name of a setting, which is a word of the code as the others are.
			require.Regexp(t, regexp.MustCompile(`^[a-z][a-z0-9_.-]*$`), w, at)
		}
	case whole, signed, host, hashed, encoded, id, device, stream, objectName, flag, settingValue, version:
	case className:
		// The one word that an owner chooses. It is the name of a class and takes no sentence, no address and no capital.
		for _, text := range typed {
			require.Equal(t, text == "anna" || text == "because", f.fits(record.TextValue(text)), "%s: %q", at, text)
		}
		return
	case list:
		noText(t, at+"[]", f.of)
		return
	case object:
		for name, m := range f {
			require.NotNil(t, m.form, "%s.%s has no form", at, name)
			noText(t, at+"."+name, m.form)
		}
		return
	default:
		t.Fatalf("%s: the form %T is not known to this test", at, f)
	}
	for _, text := range typed {
		require.False(t, f.fits(record.TextValue(text)), "%s takes %q", at, text)
	}
}

func TestKinds_NoMemberTakesFreeText(t *testing.T) {
	require.Contains(t, kinds, kindEpoch)
	require.Contains(t, kinds, kindIdle)
	for kind, members := range kinds {
		require.Equal(t, words{kind}, members["kind"].form, kind)
		require.NotContains(t, reserved, kind)
		noText(t, kind, members)
	}
}

func TestForms(t *testing.T) {
	text := record.TextValue
	hash := record.HashOf([]byte("a")).String()
	long := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("k", leastEncoded)))
	pair := object{"a": {form: whole{}}, "b": {form: whole{}, optional: true}}
	number := func(name string) record.Member { return record.Field(name, record.WholeValue(1)) }
	for name, c := range map[string]struct {
		form form
		v    record.Value
		want bool
	}{
		"word":                   {words{"a", "b"}, text("b"), true},
		"another word":           {words{"a", "b"}, text("c"), false},
		"number":                 {whole{}, record.WholeValue(0), true},
		"number below 0":         {whole{}, record.WholeValue(-1), false},
		"half a number":          {whole{}, record.NumberValue(0.5), false},
		"number as text":         {whole{}, text("1"), false},
		"hash":                   {hashed{}, text(hash), true},
		"hash in capitals":       {hashed{}, text(strings.ToUpper(hash)), false},
		"base64":                 {encoded{}, text(long), true},
		"base64 of too few":      {encoded{}, text(base64.StdEncoding.EncodeToString([]byte("short"))), false},
		"base64 with a break":    {encoded{}, text(long[:8] + "\n" + long[8:]), false},
		"id":                     {id("vp"), text("vp_01kdhs8c4e2v7m9qxw3tzr5b6n"), true},
		"id with another prefix": {id("vp"), text("vq_01kdhs8c4e2v7m9qxw3tzr5b6n"), false},
		"id without a prefix":    {id("vp"), text("01kdhs8c4e2v7m9qxw3tzr5b6n"), false},
		"id in capitals":         {id("vp"), text("vp_01KDHS8C4E2V7M9QXW3TZR5B6N"), false},
		"id too long":            {id("vp"), text("vp_01kdhs8c4e2v7m9qxw3tzr5b6n0"), false},
		"device":                 {device{}, text("0192f0c4-0000-7000-8000-00000000000a"), true},
		"device in capitals":     {device{}, text("0192F0C4-0000-7000-8000-00000000000A"), false},
		"device with a name":     {device{}, text("anna0000-0000-7000-8000-00000000000a"), false},
		"run":                    {stream{}, text("run_01KDHS8C4E2V7M9QXW3TZR5B6N"), true},
		"installation log":       {stream{}, text("install"), true},
		"run in small letters":   {stream{}, text("run_01kdhs8c4e2v7m9qxw3tzr5b6n"), false},
		"segment":                {segmentName, text("seg/0192f0c4-0000-7000-8000-00000000000a/run_01KDHS8C4E2V7M9QXW3TZR5B6N/000000000001-000000000009-0123456789abcdef.seg"), true},
		"waiting segment":        {segmentName, text("wait/0192f0c4-0000-7000-8000-00000000000a/run_01KDHS8C4E2V7M9QXW3TZR5B6N/000000000001-000000000009-0123456789abcdef.seg"), false},
		"segment of another":     {segmentName, text("seg/0192f0c4-0000-7000-8000-00000000000a/anna/000000000001-000000000009-0123456789abcdef.seg"), false},
		"key":                    {keyName, text("key/0192f0c4-0000-7000-8000-00000000000a/install/202612.key"), true},
		"key with a tail":        {keyName, text("key/0192f0c4-0000-7000-8000-00000000000a/install/202612.key.old"), false},
		"class":                  {className{}, text("long-180"), true},
		"class of 33":            {className{}, text(strings.Repeat("a", 33)), false},
		"flag":                   {flag{}, record.BoolValue(true), true},
		"flag that is false":     {flag{}, record.BoolValue(false), false},
		"list":                   {list{whole{}}, record.ArrayValue(record.WholeValue(1), record.WholeValue(2)), true},
		"empty list":             {list{whole{}}, record.ArrayValue(), true},
		"list with another":      {list{whole{}}, record.ArrayValue(record.WholeValue(1), text("a")), false},
		"no list":                {list{whole{}}, record.WholeValue(1), false},
		"object":                 {pair, record.ObjectValue(number("a"), number("b")), true},
		"object without b":       {pair, record.ObjectValue(number("a")), true},
		"object without a":       {pair, record.ObjectValue(number("b")), false},
		"object with c":          {pair, record.ObjectValue(number("a"), number("c")), false},
		"no object":              {pair, text("a"), false},
	} {
		require.Equal(t, c.want, c.form.fits(c.v), name)
	}
}

func TestKinds_WhatTheLedgerWritesItself(t *testing.T) {
	first, err := firstEntry(testSigners(t))
	require.NoError(t, err)
	require.True(t, first.Known())
	idle, err := idleEntry()
	require.NoError(t, err)
	require.True(t, idle.Known())
}

// The number of a form is what its schema ends with, and every kind has a number.
func TestForms_Numbers(t *testing.T) {
	require.Equal(t, family+strconv.Itoa(Form), schema)
	for name, number := range Forms() {
		if name == "entry.note" || name == "entry.load" {
			continue // the two kinds that the tests of this package add
		}
		require.Positive(t, number, name)
	}
	for _, name := range Writes() {
		require.Contains(t, Forms(), name)
	}
}
