package evidence

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/apitest"
	"github.com/iRavenIO/vor/internal/ingest"
	"github.com/iRavenIO/vor/internal/ledger"
)

const (
	dayOf  = int64(24 * 60 * 60 * 1_000_000)
	anna   = "vp_0000000000000000000000000a"
	ben    = "vp_0000000000000000000000000b"
	laptop = "00000000-0000-4000-8000-000000000001"
	server = "00000000-0000-4000-8000-000000000002"
)

// chain is a ledger in memory. Day 1 is block 1.
type chain struct {
	t      *testing.T
	blocks []*ledger.Block
	replay *ingest.Replay
}

func newChain(t *testing.T) *chain { return &chain{t: t, replay: ingest.NewReplay()} }

func (c *chain) Blocks(_ context.Context, n int64, each func(b *ledger.Block) error) error {
	for _, b := range c.blocks[n:] {
		if err := each(b); err != nil {
			return err
		}
	}
	return nil
}

// on writes a block on a day. A nil member is left out.
func (c *chain) on(day int64, entries ...[]record.Member) int64 {
	c.t.Helper()
	b := &ledger.Block{Header: ledger.Header{N: int64(len(c.blocks) + 1), At: day * dayOf}, Signed: []byte(`{"n":1}`)}
	for _, members := range entries {
		e, err := ledger.NewEntry(record.ObjectValue(members...))
		require.NoError(c.t, err)
		require.True(c.t, e.Known() || e.Kind == "later" || e.Kind == "epoch", string(e.Line))
		b.Entries = append(b.Entries, e)
	}
	require.NoError(c.t, c.replay.Take(b))
	_, digest, err := c.replay.Listed()
	require.NoError(c.t, err)
	b.Senders = digest
	c.blocks = append(c.blocks, b)
	return b.N
}

func by(ref string) record.Member {
	return record.Field("by", record.ObjectValue(text("kind", "person"), text("ref", ref)))
}

var hashed = "sha384:" + strings.Repeat("ab", 48)

// stated gives an entry of a rule with the state after it.
func (c *chain) stated(members ...record.Member) []record.Member {
	c.t.Helper()
	e, err := ledger.NewEntry(record.ObjectValue(append(slices.Clone(members), text("state", hashed))...))
	require.NoError(c.t, err)
	require.True(c.t, e.Known(), string(e.Line))
	next := ingest.NewReplay()
	for _, b := range c.blocks {
		require.NoError(c.t, next.Take(b))
	}
	require.NoError(c.t, next.Take(&ledger.Block{Header: ledger.Header{N: int64(len(c.blocks) + 1)}, Entries: []ledger.Entry{e}}))
	_, _, state := next.Rules()
	return append(members, text("state", state))
}

func (c *chain) enrolled(id, device string) []record.Member {
	var keys []record.Value
	for _, s := range apitest.SignersOf(c.t, device[len(device)-1]) {
		k := s.Public()
		keys = append(keys, record.ObjectValue(text("alg", k.Algorithm()), text("key_id", k.ID()), text("public_key", base64.StdEncoding.EncodeToString(k.Raw()))))
	}
	return []record.Member{text("kind", "sender"), text("act", "enrolled"), text("id", id), text("device_id", device), text("owner", anna),
		text("sort", "device"), text("statement", base64.StdEncoding.EncodeToString(bytes.Repeat([]byte("statement"), 20))), record.Field("keys", record.ArrayValue(keys...)), by(anna)}
}

func approved(id, device string) []record.Member {
	return []record.Member{text("kind", "sender"), text("act", "approved"), text("id", id), text("device_id", device), text("class", "default"), by(ben)}
}

func segment(device string, first, last int64) []record.Member {
	return []record.Member{text("kind", "segment"), text("device_id", device), text("stream", "install"), whole("first", first), whole("last", last),
		text("head", hashed), text("object", fmt.Sprintf("seg/%s/install/%012d-%012d-0123456789abcdef.seg", device, first, last)), text("object_hash", hashed), text("plain_hash", hashed), text("key", "key/"+device+"/install/202701.key"),
		whole("seal_seq", last), whole("seal_ts", 1)}
}

func (b *Book) lines(t *testing.T, name string) (out []map[string]any) {
	t.Helper()
	for line := range bytes.Lines(b.Lists[name]) {
		var one map[string]any
		require.NoError(t, json.Unmarshal(line, &one))
		out = append(out, one)
	}
	return out
}

func of(lines []map[string]any, what string) (out []map[string]any) {
	for _, l := range lines {
		if l["of"] == what {
			out = append(out, l)
		}
	}
	return out
}

const (
	sndLaptop = "snd_01kdhs8c4e2v7m9qxw3tzr5b6n"
	sndServer = "snd_01kdhs8c4e2v7m9qxw3tzr5b7n"
	sndNew    = "snd_01kdhs8c4e2v7m9qxw3tzr5b8n"
)

// year is a ledger of a year and a half: a hold at its begin, and a period from day 400 to day 460.
func year(t *testing.T) *chain {
	c := newChain(t)
	c.on(1, []record.Member{text("kind", "idle")})
	c.on(2, c.enrolled(sndLaptop, laptop), c.enrolled(sndServer, server))
	c.on(3, approved(sndLaptop, laptop), approved(sndServer, server))
	c.on(4, c.stated(text("kind", "hold"), text("id", "vh_01kdhs8c4e2v7m9qxw3tzr5b6n"), text("scope", "stream"), text("device_id", laptop), text("stream", "install"),
		text("said", hashed), text("note", "vnt_01kdhs8c4e2v7m9qxw3tzr5b6n"), by(anna)))
	for day := int64(5); day < 430; day += 7 {
		c.on(day, segment(laptop, day, day+6), segment(server, day, day+6))
	}
	c.on(431, []record.Member{text("kind", "alert"), text("key", "vor.sender.silent"), text("state", "raised")})
	c.on(432, segment(laptop, 432, 440))
	c.on(441, segment(laptop, 441, 450))
	c.on(446, segment(server, 441, 450), []record.Member{text("kind", "alert"), text("key", "vor.sender.silent"), text("state", "cleared")})
	c.on(450, segment(laptop, 451, 460), segment(server, 451, 460), c.enrolled(sndNew, "00000000-0000-4000-8000-000000000003"))
	c.on(470, segment(laptop, 461, 470))
	c.on(480, []record.Member{text("kind", "epoch")})
	c.on(481, segment(laptop, 471, 480))
	return c
}

func read(t *testing.T, c *chain, from, to int64) *Book {
	t.Helper()
	book, err := Read(t.Context(), c, Period{From: from * dayOf, To: to * dayOf, Silent: 14 * 24 * time.Hour})
	require.NoError(t, err)
	return book
}

// A hold of a year before is in the opening, and the lines of it hash to what the signed blocks name.
func TestRead_WhatStoodBefore(t *testing.T) {
	c := year(t)
	book := read(t, c, 400, 460)
	lines := book.lines(t, Opening)
	head := of(lines, "opening")[0]
	require.EqualValues(t, 4, head["state_block"])
	require.EqualValues(t, 4, book.First, "the blocks run from the one with the state")
	require.True(t, book.Holds(4) && book.Holds(50))

	hashOf := func(what string) []record.Value {
		var out []record.Value
		for line := range bytes.Lines(book.Lists[Opening]) {
			v, err := record.Parse(bytes.TrimSpace(line), record.MaxLine)
			require.NoError(t, err)
			if is, _ := v.Get("of").Text(); is == what {
				out = append(out, v.Get("is"))
			}
		}
		return out
	}
	require.Len(t, hashOf("hold"), 1)
	state, err := record.ObjectValue(record.Field("classes", record.ArrayValue(hashOf("class")...)), record.Field("holds", record.ArrayValue(hashOf("hold")...))).Canonical()
	require.NoError(t, err)
	stood, _ := c.blocks[3].Entries[0].Value.Get("state").Text()
	require.Equal(t, stood, "sha384:"+record.DigestOf(state).SHA384)
	senders, err := record.ArrayValue(hashOf("sender")...).Canonical()
	require.NoError(t, err)
	n := int64(head["senders_block"].(float64))
	require.Less(t, c.blocks[n-1].At, 400*dayOf)
	require.GreaterOrEqual(t, c.blocks[n].At, 400*dayOf)
	require.Equal(t, c.blocks[n-1].Senders, record.HashOf(senders))
}

// The silence of a sender is computed, names its blocks, and brings the sender into the list of those that did not send.
func TestRead_Silence(t *testing.T) {
	c := year(t)
	book := read(t, c, 400, 460)
	silent := of(book.lines(t, Coverage), "silent")
	require.Len(t, silent, 1)
	require.Equal(t, [3]any{server, true, true}, [3]any{silent[0]["device_id"], silent[0]["computed"], silent[0]["ended"]})
	require.GreaterOrEqual(t, int64(silent[0]["to"].(float64)-silent[0]["from"].(float64)), 20*dayOf)
	for _, n := range silent[0]["blocks"].([]any) {
		require.True(t, book.Holds(int64(n.(float64))))
	}
	why := map[any]any{}
	for _, l := range book.lines(t, NotSending) {
		why[l["sender"]] = l["why"]
	}
	require.Equal(t, map[any]any{sndServer: "silent", sndNew: "pending"}, why)
	heard := of(book.lines(t, Coverage), "receipts")
	require.Len(t, heard, 3)

	// A silence that goes on ends with the period.
	c.on(600, []record.Member{text("kind", "idle")})
	going := of(read(t, c, 490, 590).lines(t, Coverage), "silent")
	require.Len(t, going, 2)
	require.Equal(t, [2]any{false, float64(590 * dayOf)}, [2]any{going[0]["ended"], going[0]["to"]})
}

// The blocks have no gap from before the period to after it. One with new receipt keys comes too, whenever it was.
func TestRead_Blocks(t *testing.T) {
	c := year(t)
	book := read(t, c, 420, 460)
	first, after := c.blocks[book.Last-1], int64(0)
	require.EqualValues(t, 470*dayOf, first.At)
	for _, b := range c.blocks {
		if b.At > 460*dayOf && b.N != book.Last && book.Holds(b.N) {
			after = b.At
		}
	}
	require.EqualValues(t, 480*dayOf, after)
	require.Equal(t, c.blocks[len(c.blocks)-1], book.Head)

	whole := read(t, c, 0, 1000)
	require.EqualValues(t, 1, whole.First)
	require.EqualValues(t, len(c.blocks), whole.Last)
	require.Empty(t, whole.Lists[Opening])
}

// Each entry of the period has its line with the hash that the block gives, and every kind that is written has a file.
func TestRead_EachEntryHasItsLine(t *testing.T) {
	c := year(t)
	c.on(482, []record.Member{text("kind", "alert"), text("key", "vor.check.failed"), text("state", "raised")})
	c.on(483, []record.Member{text("kind", "alert"), text("key", "vor.check.failed"), text("note", "vnt_01kdhs8c4e2v7m9qxw3tzr5b6n"), text("said", hashed), by(ben)})
	c.on(484, []record.Member{text("kind", "later"), whole("block", 7), text("who", ben)})
	c.on(485, c.stated(text("kind", "release"), text("hold", "vh_01kdhs8c4e2v7m9qxw3tzr5b6n"), text("said", hashed), text("note", "vnt_01kdhs8c4e2v7m9qxw3tzr5b6n"), by(anna)))
	book := read(t, c, 0, 500)
	lines := map[string]string{}
	for name := range book.Lists {
		for _, l := range book.lines(t, name) {
			if hash, ok := l["entry_hash"].(string); ok {
				lines[hash] = name
				require.True(t, book.Holds(int64(l["block"].(float64))))
			}
		}
	}
	for _, b := range c.blocks {
		for _, e := range b.Entries {
			if slices.Contains(Left, e.Kind) {
				continue
			}
			want := lists[e.Kind]
			if want == "" {
				want = Other
			}
			require.Equal(t, want, lines[e.Hash.String()], e.Kind)
		}
	}
	require.Equal(t, []string{anna, ben}, book.Refs)
	alerts := of(book.lines(t, Failures), "alert")
	require.Len(t, alerts, 2)
	require.Contains(t, alerts[0], "to")
	require.NotContains(t, alerts[1], "to", "it stands")
	require.Equal(t, "vnt_01kdhs8c4e2v7m9qxw3tzr5b6n", alerts[1]["note"])

	for _, kind := range ledger.Kinds() {
		require.True(t, lists[kind] != "" || slices.Contains(Left, kind), "no file for the kind %s", kind)
	}
}

// A review that was written after the period covers it, and what no review covers is listed.
func TestRead_Reviews(t *testing.T) {
	c := year(t)
	c.on(490, []record.Member{text("kind", "review"), text("scope", "tenant"), whole("from", 410*dayOf), whole("to", 450*dayOf), text("result", "clean"),
		text("said", hashed), text("note", "vnt_01kdhs8c4e2v7m9qxw3tzr5b6n"), by(ben)})
	book := read(t, c, 400, 460)
	lines := book.lines(t, Reviews)
	require.Len(t, lines, 3)
	require.Equal(t, "review", lines[0]["kind"])
	require.True(t, book.Holds(int64(lines[0]["block"].(float64))))
	gaps := of(lines, "gap")
	require.Equal(t, [4]float64{float64(400 * dayOf), float64(410 * dayOf), float64(450 * dayOf), float64(460 * dayOf)},
		[4]float64{gaps[0]["from"].(float64), gaps[0]["to"].(float64), gaps[1]["from"].(float64), gaps[1]["to"].(float64)})
}

// A ledger whose entries do not give what a header or an entry names makes no package.
func TestRead_WhatDoesNotFit(t *testing.T) {
	c := year(t)
	c.blocks[20].Senders = record.Hash{}
	_, err := Read(t.Context(), c, Period{From: c.blocks[21].At, To: 460 * dayOf})
	require.ErrorContains(t, err, "other senders")
}

// The package says what it cannot show first, and never says that somebody fulfils a rule.
func TestTexts(t *testing.T) {
	book := read(t, year(t), 400, 460)
	p := Period{From: 400 * dayOf, To: 460 * dayOf, Silent: 14 * 24 * time.Hour}
	readme := string(WriteReadme(p, book, true, 2))
	require.True(t, strings.HasPrefix(readme, "Vör sees only what was sent to it. A system that never sent is not in this package.\n"))
	require.Contains(t, readme, "evidence for")
	for name := range book.Lists {
		require.Contains(t, readme, "- "+name+":")
	}
	manifest, err := WriteManifest(About{Origin: "https://vor.test", From: p.From, To: p.To, Made: time.UnixMicro(1), Head: []byte(`{"n":1}`),
		Files: []File{{Name: "b"}, {Name: "a"}}})
	require.NoError(t, err)
	require.Less(t, bytes.Index(manifest, []byte(`"a"`)), bytes.Index(manifest, []byte(`"b"`)))
	for _, text := range []string{readme, string(manifest), string(WriteReadme(p, book, false, 0))} {
		for _, word := range []string{"compliant", "certified", "meets"} {
			require.NotContains(t, strings.ToLower(text), word)
		}
	}
}
