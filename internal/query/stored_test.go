package query

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/apitest"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/segment"
	"github.com/iRavenIO/vor/internal/verify"
)

const deviceThree = "0192f0c4-0000-7000-8000-000000000003"

// sent is a real log of a device, held as Vör holds it: the records in segments, an entry for each in a block, and the
// installation log as bodies.
type sent struct {
	w      *world
	d      *apitest.Sender
	is     domain.Listed
	run    string
	last   int64
	folder string
	path   string
}

func field(name, text string) record.Member { return record.Field(name, record.TextValue(text)) }

// hold puts the stretch first to last of a stream into a segment, and its entry into a block of its own.
func (s *sent) hold(stream string, first, last int64, lines, seals [][]byte) {
	s.w.t.Helper()
	n := int64(len(s.w.h.blocks) + 1)
	object, key := "seg/"+stream+"/"+string(rune('a'+n)), "key/"+stream
	entry, err := ledger.NewEntry(record.ObjectValue(field("kind", ledger.KindSegment), field("device_id", s.d.Device), field("stream", stream),
		record.Field("first", record.WholeValue(first)), record.Field("last", record.WholeValue(last)),
		field("head", record.HashOf(lines[len(lines)-1]).String()), field("object", object), field("key", key)))
	require.NoError(s.w.t, err)
	s.w.h.blocks = append(s.w.h.blocks, &ledger.Block{Header: ledger.Header{N: n}, Entries: []ledger.Entry{entry}})
	s.w.h.segments[s.is.Owner+" "+s.d.Device+" "+stream+" "+object+" "+key] = segment.Content{First: first, Last: last, Records: lines, Seals: seals}
	name := s.d.Device + " " + stream
	s.w.h.stretches[name] = append(s.w.h.stretches[name], domain.Stretch{First: first, Last: last, Object: object, Key: key, Block: n})
}

// send makes a device with a run, ended or not, and holds all of it.
func send(t *testing.T, ended bool) *sent {
	t.Helper()
	w := newWorld(t)
	d := apitest.NewSender(t, deviceThree, 7)
	s := &sent{w: w, d: d, run: d.NewRun(t)}
	s.is = domain.Listed{Sender: domain.Sender{ID: "snd_" + ids.New("snd")[4:], DeviceID: d.Device, Owner: ids.New("vp"), Sort: "device",
		State: domain.SenderActive, Class: "default", Block: 2}}
	for _, signer := range d.Signers {
		key := signer.Public()
		s.is.Keys = append(s.is.Keys, domain.SenderKey{Alg: key.Algorithm(), ID: key.ID(), Public: key.Raw(), From: 2})
	}
	w.h.senders = append(w.h.senders, s.is)
	d.Add(t, s.run, 3)
	cut := d.Seal(t, s.run)
	d.Add(t, s.run, 2)
	if s.last = d.Seal(t, s.run); ended {
		s.last = d.End(t, s.run)
	}
	for _, stretch := range [][2]int64{{1, cut}, {cut + 1, s.last}} {
		lines, seals := d.Lines(t, s.run, stretch[0], stretch[1])
		s.hold(s.run, stretch[0], stretch[1], lines, seals)
	}
	entries, seals := d.Entries(t, 1, 0)
	var bodies [][]byte
	for _, e := range entries {
		bodies = append(bodies, e.Body)
	}
	s.hold(record.StreamInstall, 1, int64(len(bodies)), bodies, seals)
	w.h.streams = append(w.h.streams,
		domain.StreamHead{Stream: domain.Stream{Device: d.Device, ID: s.run, Seq: s.last, Records: s.last, State: domain.StreamOpen}},
		domain.StreamHead{Stream: domain.Stream{Device: d.Device, ID: record.StreamInstall, Seq: int64(len(bodies)), Records: int64(len(bodies))}})
	s.folder = s.is.Owner + " " + d.Device + " " + s.run + " "
	s.path = "/vor/v1/senders/" + s.is.ID + "/streams/" + s.run + "/verify"
	return s
}

func (s *sent) verify() map[string]any {
	s.w.t.Helper()
	status, answer, code := s.w.call(http.MethodPost, s.w.reader, s.path)
	require.Equal(s.w.t, 200, status, "%s %v", code, answer)
	return answer
}

func TestVerify_AnEndedRunIsProven(t *testing.T) {
	s := send(t, true)
	require.Equal(t, map[string]any{"verdict": "proven", "records": float64(s.last), "sealed_through": float64(s.last)}, s.verify())
}

func TestVerify_ALiveRunIsNotEnded(t *testing.T) {
	s := send(t, false)
	require.Equal(t, map[string]any{"verdict": "not_ended", "records": float64(s.last), "sealed_through": float64(s.last)}, s.verify())
}

func TestVerify_Faults(t *testing.T) {
	s := send(t, true)
	stretches := s.w.h.stretches[s.d.Device+" "+s.run]
	first := s.folder + stretches[0].Object + " " + stretches[0].Key
	good := s.w.h.segments[first]
	faultOf := func() map[string]any {
		t.Helper()
		answer := s.verify()
		require.Equal(t, "fault", answer["verdict"])
		require.NotZero(t, answer["faults"])
		return answer["fault"].(map[string]any)
	}

	// A record of a stored segment was changed, in a way that the segment still opens.
	changed := good
	changed.Records = append([][]byte{}, good.Records...)
	changed.Records[1] = append([]byte{}, good.Records[1]...)
	changed.Records[1][len(changed.Records[1])-3] ^= 1
	s.w.h.segments[first] = changed
	require.Equal(t, map[string]any{"kind": "link", "seq": 3.0}, faultOf())

	// Its last record was changed: the entry of the ledger names another hash.
	changed.Records = append([][]byte{}, good.Records...)
	last := len(changed.Records) - 1
	changed.Records[last] = append([]byte{}, good.Records[last]...)
	changed.Records[last][len(changed.Records[last])-3] ^= 1
	s.w.h.segments[first] = changed
	require.Equal(t, map[string]any{"kind": verify.FaultHead, "seq": float64(stretches[0].Last), "block": float64(stretches[0].Block)}, faultOf())

	// A record is gone from the segment.
	changed.Records = good.Records[:last]
	s.w.h.segments[first] = changed
	require.Contains(t, []any{verify.FaultHead, verify.FaultCount, "link", "seq"}, faultOf()["kind"])
	s.w.h.segments[first] = good

	// The segment does not open at all, or its block does not.
	s.w.h.damaged = stretches[1].Object
	require.Equal(t, map[string]any{"kind": "segment", "seq": float64(stretches[1].First), "block": float64(stretches[1].Block)}, faultOf())
	s.w.h.damaged = ""
	s.w.h.keyGone = stretches[1].Object
	require.Equal(t, map[string]any{"kind": "key", "seq": float64(stretches[1].First), "block": float64(stretches[1].Block)}, faultOf())
	s.w.h.keyGone = ""
	s.w.h.badBlock = stretches[0].Block
	require.Equal(t, map[string]any{"kind": "block", "block": float64(stretches[0].Block)}, faultOf())
	s.w.h.badBlock = 0

	// The keys of another device: no seal holds.
	keys := s.w.h.senders[len(s.w.h.senders)-1].Keys
	for i, signer := range apitest.NewSender(t, deviceThree, 8).Signers {
		keys[i].Public = signer.Public().Raw()
	}
	require.Contains(t, faultOf()["kind"], "seal")
}

// The data key of a deleted installation log is gone. The run is then checked as one of a device that never sent its log.
func TestVerify_AfterTheInstallationLogWasDeleted(t *testing.T) {
	s := send(t, true)
	log := s.w.h.stretches[s.d.Device+" "+record.StreamInstall][0]
	s.w.h.keyGone = log.Object
	s.w.h.ended = map[string][]domain.Deletion{s.d.Device + "/" + record.StreamInstall: {{ID: "vdl_1", Device: s.d.Device,
		Stream: record.StreamInstall, First: 1, Last: log.Last}}}
	require.Equal(t, map[string]any{"verdict": "proven", "records": float64(s.last), "sealed_through": float64(s.last)}, s.verify())
}

func TestVerify_WhatIsNoCheck(t *testing.T) {
	s := send(t, true)
	post := func(token, path string) (int, map[string]any, string) { return s.w.call(http.MethodPost, token, path) }
	base := "/vor/v1/senders/" + s.is.ID + "/streams/"

	status, _, code := post(s.w.guest, s.path)
	require.Equal(t, [2]any{403, "forbidden"}, [2]any{status, code})
	status, _, _ = post("no token", s.path)
	require.Equal(t, 401, status)
	status, answer, code := post(s.w.reader, s.path+"?deep=true")
	require.Equal(t, [2]any{400, "invalid_request"}, [2]any{status, code})
	require.Equal(t, "deep", answer["field"])
	// The installation log is no run.
	status, answer, code = post(s.w.reader, base+record.StreamInstall+"/verify")
	require.Equal(t, [2]any{400, "invalid_request"}, [2]any{status, code})
	require.Equal(t, "stream", answer["field"])
	status, _, code = post(s.w.reader, base+"run_01JABCDEFGHJKMNPQRSTVWXYZ9/verify")
	require.Equal(t, [2]any{404, "stream_not_found"}, [2]any{status, code})
	status, _, code = post(s.w.reader, "/vor/v1/senders/snd_"+ids.New("snd")[4:]+"/streams/"+s.run+"/verify")
	require.Equal(t, [2]any{404, "sender_not_found"}, [2]any{status, code})

	// More records than one check goes over: nothing is read.
	for i := range s.w.h.streams {
		if s.w.h.streams[i].ID == s.run {
			s.w.h.streams[i].Seq = verify.MaxRecords + 1
		}
	}
	s.w.h.read = nil
	status, answer, code = post(s.w.reader, s.path)
	require.Equal(t, [2]any{413, "verify_too_large"}, [2]any{status, code})
	require.Equal(t, float64(verify.MaxRecords), answer["most"])
	require.Empty(t, s.w.h.read)
	for i := range s.w.h.streams {
		if s.w.h.streams[i].ID == s.run {
			s.w.h.streams[i].Seq = s.last
		}
	}

	// The index names a block that has no entry for the segment: that is the index, and no fault of the run.
	name := s.d.Device + " " + s.run
	s.w.h.stretches[name][0].Block = s.w.h.stretches[name][1].Block
	status, answer, code = post(s.w.reader, s.path)
	require.Equal(t, [2]any{503, "store_unavailable"}, [2]any{status, code})
	require.Equal(t, "index", answer["store"])
	// A store that does not answer is no verdict either.
	s.w.h.noObjects = true
	status, answer, code = post(s.w.reader, s.path)
	require.Equal(t, [2]any{503, "store_unavailable"}, [2]any{status, code})
	require.Equal(t, "objects", answer["store"])
}
