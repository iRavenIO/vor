package ingest

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"regexp"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/errs"
)

// The limits of a batch. A batch over one of them is refused before a record or a seal is read.
const (
	batchSchema = "vor-batch/v1"
	// BatchForm is the number of the form of a batch in forms.txt. The schema ends with it. HintForm is that of what the
	// cache keeps of a head.
	BatchForm  = 1
	HintForm   = 1
	sealSchema = "aviary-seal/v1"
	maxRecords = 5000
	maxRecord  = 32768
	maxSeals   = 16
	// maxSealLine is the longest line that can hold a seal of record.MaxSeal bytes.
	maxSealLine = 4*((record.MaxSeal+2)/3) + 64
	maxHeader   = 64 << 10 // with the signed header that a sender knows
)

// The reasons of a refused batch.
const (
	reasonForm     = "form"
	reasonEnvelope = "envelope"
	reasonHash     = "hash"
	reasonLink     = "link"
	reasonSchema   = "schema"
	reasonSeal     = "seal"
	reasonMember   = "member"
)

func init() {
	errs.Register("batch_too_large", 413, "The batch is over a limit: its bytes, its records, one record, its seals or one seal.")
	errs.Register("batch_refused", 422, "The batch is not a stretch of one stream that a seal covers. Nothing of it is held.")
	errs.Register("stream_gap", 409, "The batch begins beyond the record after the held head of its stream.")
	errs.Register("sender_pending", 409, "The sender waits for its approval.")
}

var deviceForm = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// refusal is the error of a batch of which nothing is held. seq is 0 where no record is meant.
func refusal(reason string, seq int64) error {
	return errs.New("batch_refused", map[string]any{"reason": reason, "seq": seq})
}

// Batch is one stretch of one stream, as a sender posts it. Records holds the stored bytes of each record, and Seals the
// signed bytes of each seal. Nothing in it is checked beyond its form.
type Batch struct {
	// Records are the records as they were sent, or for an installation log the bodies of its entries.
	Device, Stream, RecordSchema string
	// First is the sequence of the first record.
	First          int64
	Records, Seals [][]byte
	// Known is the newest signed header that the sender holds, or nil. It is not nil for one that cannot be read.
	Known []byte
}

// Last is the sequence of the last record.
func (b Batch) Last() int64 { return b.First + int64(len(b.Records)) - 1 }

// ReadBatch reads the body of a batch: a header line, then the records, then the seals, each line ended by one line
// feed. The bytes are taken as they are and never repaired. most is the most bytes of a body.
func ReadBatch(body []byte, most int64) (Batch, error) {
	if int64(len(body)) > most {
		return Batch{}, errs.New("batch_too_large")
	}
	if len(body) == 0 || body[len(body)-1] != '\n' {
		return Batch{}, refusal(reasonForm, 0)
	}
	lines := bytes.Split(body[:len(body)-1], []byte{'\n'})
	if len(lines) > 1+maxRecords+maxSeals {
		return Batch{}, errs.New("batch_too_large")
	}
	if len(lines[0]) > maxHeader {
		return Batch{}, refusal(reasonForm, 0)
	}
	var head struct {
		Schema       string          `json:"schema"`
		Device       string          `json:"device_id"`
		Stream       string          `json:"stream"`
		RecordSchema string          `json:"record_schema"`
		First        int64           `json:"first"`
		Records      int             `json:"records"`
		Seals        int             `json:"seals"`
		Known        json.RawMessage `json:"known"`
	}
	if !strict(lines[0], &head) || head.Schema != batchSchema || !deviceForm.MatchString(head.Device) || head.First < 1 ||
		head.Records < 1 || head.Seals < 0 {
		return Batch{}, refusal(reasonForm, 0)
	}
	if head.Records > maxRecords || head.Seals > maxSeals {
		return Batch{}, errs.New("batch_too_large")
	}
	if len(lines) != 1+head.Records+head.Seals {
		return Batch{}, refusal(reasonForm, 0)
	}
	out := Batch{Device: head.Device, Stream: head.Stream, RecordSchema: head.RecordSchema, First: head.First,
		Records: lines[1 : 1+head.Records], Known: knownOf(head.Known)}
	if out.Last() < out.First {
		return Batch{}, refusal(reasonForm, 0)
	}
	sealLines := lines[1+head.Records:]
	for _, line := range out.Records {
		if len(line) > maxRecord {
			return Batch{}, errs.New("batch_too_large")
		}
	}
	for _, line := range sealLines {
		if len(line) > maxSealLine {
			return Batch{}, errs.New("batch_too_large")
		}
	}
	// From here on the lines are read.
	for i, line := range out.Records {
		if len(line) == 0 {
			return Batch{}, refusal(reasonForm, out.First+int64(i))
		}
	}
	for _, line := range sealLines {
		var seal struct {
			Schema string `json:"schema"`
			Bytes  string `json:"bytes"`
		}
		if !strict(line, &seal) || seal.Schema != sealSchema {
			return Batch{}, refusal(reasonForm, 0)
		}
		signed, err := base64.StdEncoding.DecodeString(seal.Bytes)
		if err != nil || len(signed) == 0 {
			return Batch{}, refusal(reasonForm, 0)
		}
		if len(signed) > record.MaxSeal {
			return Batch{}, errs.New("batch_too_large")
		}
		out.Seals = append(out.Seals, signed)
	}
	// The log of a run, that of a service and the installation log are taken. Every other schema is for a later version.
	switch {
	case (out.RecordSchema == record.Schema || out.RecordSchema == record.SchemaService) && record.IsRunID(out.Stream):
	case out.RecordSchema == installSchema && out.Stream == record.StreamInstall:
		bodies := make([][]byte, len(out.Records))
		for i, line := range out.Records {
			body, err := entryBody(line, out.First+int64(i))
			if err != nil {
				return Batch{}, err
			}
			bodies[i] = body
		}
		out.Records = bodies
	default:
		return Batch{}, refusal(reasonSchema, 0)
	}
	return out, nil
}

// knownOf gives the signed header that a sender shows, or nil for none. What is no base64 is given as nothing that a key
// signed: it is ignored like every header that proves nothing.
func knownOf(member json.RawMessage) []byte {
	if len(member) == 0 || string(member) == "null" {
		return nil
	}
	var text string
	if json.Unmarshal(member, &text) != nil {
		return []byte{}
	}
	signed, err := base64.StdEncoding.DecodeString(text)
	if err != nil || signed == nil {
		return []byte{}
	}
	return signed
}

// strict reads one JSON object with no member that v does not name, and nothing after it.
func strict(line []byte, v any) bool {
	d := json.NewDecoder(bytes.NewReader(line))
	d.DisallowUnknownFields()
	if d.Decode(v) != nil {
		return false
	}
	return !d.More() && d.InputOffset() == int64(len(bytes.TrimRight(line, " ")))
}
