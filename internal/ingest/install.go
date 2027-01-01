package ingest

import (
	"bytes"
	"encoding/base64"
	"encoding/json"

	"github.com/iRavenIO/aviary/go/record"
)

// installSchema is the record schema of an installation log. Its stream is record.StreamInstall.
const installSchema = "aviary-install/v1"

// noEntry is the hash that stands beside the first entry of an installation log.
var noEntry = record.Hash{}.String()

// entryBody reads one line of an installation log, as Aviary's export file has it, and gives the body of the entry.
// Everything beside the body is a copy of what the body says, and is held against it here: nothing but the body is
// hashed, so nothing but the body is kept. seq is the place of the line in the stream, which is the id of the entry.
func entryBody(line []byte, seq int64) ([]byte, error) {
	if !json.Valid(line) || bytes.TrimLeft(line, " ")[0] != '{' {
		return nil, refusal(reasonForm, seq)
	}
	var in struct {
		Schema string  `json:"schema"`
		ID     int64   `json:"id"`
		Kind   string  `json:"kind"`
		Ts     int64   `json:"ts"`
		Body   string  `json:"body"`
		Hash   string  `json:"hash"`
		Prev   string  `json:"prev_hash"`
		RunID  *string `json:"run_id"`
	}
	wrong := refusal(reasonEnvelope, seq)
	if !strict(line, &in) || in.Schema != installSchema || in.ID != seq {
		return nil, wrong // a record of a run in the place of an entry is one of these
	}
	body, err := base64.StdEncoding.DecodeString(in.Body)
	if err != nil || len(body) == 0 {
		return nil, wrong
	}
	said, err := record.Parse(body, record.MaxLine)
	if err != nil || said.Kind() != record.Object || said.Get("schema").Kind() != record.Absent || said.Get("seq").Kind() != record.Absent {
		return nil, wrong // a record of a run as the body of an entry is one of these
	}
	kind, kinded := said.Get("kind").Text()
	ts, timed := said.Get("ts").Whole()
	prev := noEntry
	if link := said.Get("prev_hash"); link.Kind() != record.Absent {
		prev, _ = link.Text()
	}
	var run *string
	if of := said.Get("run_id"); of.Kind() != record.Absent {
		text, _ := of.Text()
		run = &text
	}
	if !kinded || in.Kind != kind || !timed || in.Ts != ts || in.Hash != record.HashOf(body).String() || in.Prev != prev ||
		(in.RunID == nil) != (run == nil) || (run != nil && *in.RunID != *run) {
		return nil, wrong
	}
	return body, nil
}

// prevOf gives what a record says is before it, as text: "" when it says nothing, or for an installation entry the hash
// of nothing.
func prevOf(schema string, line []byte) (string, bool) {
	if schema != installSchema {
		r, err := record.Read(line)
		if err != nil {
			return "", false
		}
		text, _ := r.Get("prev_hash").Text()
		return text, true
	}
	body, err := record.Parse(line, record.MaxLine)
	if err != nil {
		return "", false
	}
	text, _ := body.Get("prev_hash").Text()
	if text == noEntry {
		text = ""
	}
	return text, true
}

// below checks the entries of an installation log from the one that a seal names down to the first of the batch: the
// sealed one with its seal, each one under it through the link of the one above. This is what proves their ids.
func below(b Batch, seal *record.Seal) (int64, bool) {
	at := seal.Seq
	prev, ok := prevOf(b.RecordSchema, b.Records[at-b.First])
	if !ok {
		return at, false
	}
	e := record.Envelope{Schema: b.RecordSchema, Sender: b.Device, Stream: b.Stream, Sequence: at, Prev: prev}
	if _, err := e.Check(b.Records[at-b.First], seal); err != nil {
		return at, false
	}
	for at--; at >= b.First; at-- {
		var err error
		if e, _, err = e.CheckBelow(b.Records[at-b.First]); err != nil {
			return at, false
		}
	}
	return 0, true
}
