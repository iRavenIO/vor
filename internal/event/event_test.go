package event

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
)

// The kept records are one review, one mail, and one act that was refused. They stand for what a sender writes.
func kept(t *testing.T, file string) []string {
	t.Helper()
	all, err := os.ReadFile("testdata/" + file)
	require.NoError(t, err)
	return strings.Split(strings.TrimSpace(string(all)), "\n")
}

func read(t *testing.T, line string) record.Record {
	t.Helper()
	r, err := record.Read([]byte(line))
	require.NoError(t, err)
	return r
}

func TestAct_AReviewAndAMailHaveOneForm(t *testing.T) {
	lines := kept(t, "act-1.jsonl")
	digest := "sha384:" + strings.Repeat("ab", 48)
	review, ok := ReadAct(read(t, lines[0]))
	require.True(t, ok)
	require.Equal(t, Done{Digest: digest, Action: "review.submit", Class: "write", PlaceKind: "github", Place: "iRavenIO/vor", PlaceID: "#12",
		For: "usr_anna", By: "cli_goose", Run: "run_01KE0000000000000000000001", Kit: "reviewer", KitDigest: digest, Policy: "outside", PolicyVersion: 7,
		Grant: "gra_1", Block: "reviews", Evidence: []Evidence{{"check", "chk_1", "svc_norn"}, {"judges", "jdg_1", "svc_kvasir"}}, Trust: "member",
		Closed: 1, Nth: 2, Most: 5, Result: Sent}, review)
	mail, ok := ReadAct(read(t, lines[1]))
	require.True(t, ok)
	require.Equal(t, Done{Digest: digest, Action: "mail.send", Class: "send", PlaceKind: "mail", Place: "acc_1", For: "usr_anna", By: "usr_anna",
		Evidence: []Evidence{{"yes", "yes_1", "usr_anna"}}, Try: true, Result: Held}, mail)
	refused, ok := ReadAct(read(t, lines[2]))
	require.True(t, ok)
	require.Equal(t, [2]string{Refused, "no-strangers"}, [2]string{refused.Result, refused.ResultRule})
}

func TestAct_WhatIsNotOfTheFormIsNamed(t *testing.T) {
	good := kept(t, "act-1.jsonl")[0]
	for _, c := range []struct{ from, to, path string }{
		{`"class":"write"`, `"class":"danger"`, "attrs.subject.class"},
		{`"place":"iRavenIO/vor"`, `"place":"the third room"`, "attrs.place.place"},
		{`"for":"usr_anna"`, `"for":"anna@example.com"`, "attrs.for"},
		{`"by":"cli_goose",`, ``, "attrs.by"},
		{`"kind":"judges"`, `"kind":"rumour"`, "attrs.evidence[1].kind"},
		{`"is":"sent"`, `"is":"refused"`, "attrs.result.rule"},
		{`"is":"sent"`, `"is":"sent","rule":"no-strangers"`, "attrs.result.rule"},
		{`"trust":"member"`, `"trust":"friend"`, "attrs.read.trust"},
		{`"nth":2`, `"nth":-2`, "attrs.count.nth"},
	} {
		require.Contains(t, good, c.from)
		line := strings.Replace(good, c.from, c.to, 1)
		wrong, _ := CheckRecord([]byte(line))
		require.Equal(t, c.path, wrong)
		_, ok := ReadAct(read(t, line))
		require.False(t, ok)
	}
	wrong, _ := Check(Act, record.Value{})
	require.Equal(t, "attrs", wrong)
}

// A member with content is kept in the record. It is counted, and what it says goes nowhere.
func TestAct_AMemberThatTheFormDoesNotName(t *testing.T) {
	line := strings.Replace(kept(t, "act-1.jsonl")[0], `"place":{`, `"place":{"door":"left",`, 1)
	line = strings.Replace(line, `"attrs":{`, `"attrs":{"body":"Dear Anna",`, 1)
	wrong, unknown := CheckRecord([]byte(line))
	require.Empty(t, wrong)
	require.Equal(t, 2, unknown)
}

func TestCheck_AnotherAction(t *testing.T) {
	wrong, unknown := Check("user.sign-in", record.ObjectValue(record.Field("for", record.TextValue("a b"))))
	require.Empty(t, wrong)
	require.Zero(t, unknown)
}

func TestRun_ThreePartsAreThreePairs(t *testing.T) {
	digest := "sha384:" + strings.Repeat("ab", 48)
	var all []Part
	for _, line := range kept(t, "run-1.jsonl") {
		part, ok := ReadPart(read(t, line))
		require.True(t, ok, line)
		all = append(all, part)
	}
	require.Len(t, all, 6)
	for i, p := range all {
		require.Equal(t, []any{"run_01KE0000000000000000000001", int64(i/2 + 1), i%2 == 1}, []any{p.Run, p.Part, p.Ended})
	}
	require.Equal(t, Part{Run: "run_01KE0000000000000000000001", Part: 1, OriginKind: "wish", Origin: "wsh_1", OriginEvent: "evt_7", For: "usr_anna",
		Scopes: []string{"repo:read", "huginn.call"}, Credits: 50000, Calls: 400, Seconds: 3600, Need: []string{"inside"}, Policy: []Answer{{"run", 1, 12}},
		Kit: "reviewer", KitDigest: digest, Level: "isolated", ToolsDigest: digest, Tools: []string{"review.submit", "repo.read"},
		Profiles: []Profile{{"reviewer", digest}}}, all[0])
	end := all[5]
	require.Equal(t, []any{"done", "finished", int64(1), int64(0), int64(1), int64(0), int64(120)}, []any{end.End, end.Cause, end.Sent, end.Refused, end.Held, end.Unsure, end.Cost})
}

func TestRun_WhatIsNotOfTheFormIsNamed(t *testing.T) {
	lines := kept(t, "run-1.jsonl")
	for _, c := range []struct {
		line           int
		from, to, path string
	}{
		{0, `"part":1`, `"part":0`, "attrs.part"},
		{0, `"kind":"wish"`, `"kind":"whim"`, "attrs.origin.kind"},
		{0, `"need":["inside"]`, `"need":["inside","on a friday"]`, "attrs.frame.need"},
		{0, `"seq":12`, `"seq":"12"`, "attrs.policy[0].seq"},
		{0, `"tools":["review.submit"`, `"tools":["Review"`, "attrs.tools"},
		{1, `"end":"waiting"`, `"end":"It waits for Anna"`, "attrs.end"},
		{1, `"journal_digest":"sha384:`, `"journal_digest":"`, "attrs.journal_digest"},
	} {
		require.Contains(t, lines[c.line], c.from)
		wrong, _ := CheckRecord([]byte(strings.Replace(lines[c.line], c.from, c.to, 1)))
		require.Equal(t, c.path, wrong)
	}
	task := strings.Replace(lines[0], `"scopes":[`, `"scopes":[],"task":["Read the mail of Anna"],"x":[`, 1)
	wrong, unknown := CheckRecord([]byte(task))
	require.Empty(t, wrong)
	require.Equal(t, 2, unknown)
}
