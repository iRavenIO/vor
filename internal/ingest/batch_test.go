package ingest

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/stretchr/testify/require"
)

const (
	testDevice = "0190a1b2-c3d4-4e5f-8a6b-7c8d9e0f1a2b"
	mostBytes  = 8 << 20
)

func header(stream string, first, records, seals int) string {
	return fmt.Sprintf(`{"schema":"vor-batch/v1","device_id":"%s","stream":"%s","record_schema":"aviary-event/v1","first":%d,"records":%d,"seals":%d}`,
		testDevice, stream, first, records, seals)
}

func sealLine(n int) string {
	return `{"schema":"aviary-seal/v1","bytes":"` + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, n)) + `"}`
}

// reasonIn gives the code of an error and, for a refused batch, its reason.
func reasonIn(err error) string {
	var e *errs.Error
	if !errors.As(err, &e) {
		return fmt.Sprint(err)
	}
	if reason, ok := e.Details["reason"].(string); ok {
		return e.Code + " " + reason
	}
	return e.Code
}

func TestReadBatch(t *testing.T) {
	const run = "run_01JABCDEFGHJKMNPQRSTVWXYZ0"
	good := header(run, 3, 2, 1) + "\n" + `{"a":1}` + "\n" + `{"b":2}` + "\n" + sealLine(40) + "\n"
	b, err := ReadBatch([]byte(good), mostBytes)
	require.NoError(t, err)
	require.Equal(t, Batch{Device: testDevice, Stream: run, RecordSchema: record.Schema, First: 3,
		Records: [][]byte{[]byte(`{"a":1}`), []byte(`{"b":2}`)}, Seals: [][]byte{bytes.Repeat([]byte{7}, 40)}}, b)
	require.EqualValues(t, 4, b.Last())

	// The log of a service has the stream of a run and a schema of its own.
	b, err = ReadBatch([]byte(strings.Replace(good, record.Schema, record.SchemaService, 1)), mostBytes)
	require.NoError(t, err)
	require.Equal(t, record.SchemaService, b.RecordSchema)

	// The bytes of a record are taken as they are: a carriage return is part of its line.
	b, err = ReadBatch([]byte(header(run, 1, 1, 0)+"\n"+`{"a":1}`+"\r\n"), mostBytes)
	require.NoError(t, err)
	require.Equal(t, []byte(`{"a":1}`+"\r"), b.Records[0])

	records := func(n int, one string) string { return strings.Repeat(one+"\n", n) }
	for name, c := range map[string]struct{ body, want string }{
		"empty":                          {"", "batch_refused form"},
		"no line feed at the end":        {strings.TrimSuffix(good, "\n"), "batch_refused form"},
		"an empty line at the end":       {good + "\n", "batch_refused form"},
		"an empty record":                {header(run, 1, 2, 0) + "\n" + `{"a":1}` + "\n\n", "batch_refused form"},
		"no header":                      {`{"a":1}` + "\n", "batch_refused form"},
		"another schema of the batch":    {strings.Replace(good, "vor-batch/v1", "vor-batch/v2", 1), "batch_refused form"},
		"an unknown member":              {strings.Replace(good, `"first"`, `"x":1,"first"`, 1), "batch_refused form"},
		"two objects in the header":      {strings.Replace(good, "}\n", "}{}\n", 1), "batch_refused form"},
		"a device that is no id":         {strings.Replace(good, testDevice, "../../etc", 1), "batch_refused form"},
		"first is 0":                     {header(run, 0, 1, 0) + "\n" + `{"a":1}` + "\n", "batch_refused form"},
		"no record":                      {header(run, 1, 0, 0) + "\n", "batch_refused form"},
		"fewer lines than the header":    {header(run, 1, 3, 0) + "\n" + records(2, `{"a":1}`), "batch_refused form"},
		"more lines than the header":     {header(run, 1, 1, 0) + "\n" + records(2, `{"a":1}`), "batch_refused form"},
		"a seal that is no seal line":    {header(run, 1, 1, 1) + "\n" + records(2, `{"a":1}`), "batch_refused form"},
		"a seal that is not base64":      {header(run, 1, 1, 1) + "\n" + `{"a":1}` + "\n" + `{"schema":"aviary-seal/v1","bytes":"%%"}` + "\n", "batch_refused form"},
		"a seal of another schema":       {header(run, 1, 1, 1) + "\n" + `{"a":1}` + "\n" + `{"schema":"aviary-seal/v2","bytes":"AAAA"}` + "\n", "batch_refused form"},
		"the known list is left alone":   {strings.Replace(good, `"first"`, `"known":[{"seq":1}],"first"`, 1), ""},
		"the installation log":           {strings.Replace(good, run, "install", 1), "batch_refused schema"},
		"another schema of the records":  {strings.Replace(good, "aviary-event/v1", "aviary-install/v1", 1), "batch_refused schema"},
		"a stream that is no run":        {strings.Replace(good, run, "../x", 1), "batch_refused schema"},
		"over the bytes":                 {good, "batch_too_large"},
		"5,001 records":                  {header(run, 1, 5001, 0) + "\n" + records(5001, `{"a":1}`), "batch_too_large"},
		"5,001 records, said as 5,000":   {header(run, 1, 5000, 17) + "\n" + records(5018, `{"a":1}`), "batch_too_large"},
		"17 seals":                       {header(run, 1, 1, 17) + "\n" + `{"a":1}` + "\n" + records(17, sealLine(40)), "batch_too_large"},
		"a record of 32,769 bytes":       {header(run, 1, 1, 0) + "\n" + strings.Repeat("a", 32769) + "\n", "batch_too_large"},
		"a seal of 70,000 bytes":         {header(run, 1, 1, 1) + "\n" + `{"a":1}` + "\n" + sealLine(70000) + "\n", "batch_too_large"},
		"a seal of 65,537 bytes":         {header(run, 1, 1, 1) + "\n" + `{"a":1}` + "\n" + sealLine(65537) + "\n", "batch_too_large"},
		"a record of 32,768 bytes":       {header(run, 1, 1, 0) + "\n" + strings.Repeat("a", 32768) + "\n", ""},
		"a seal of 65,536 bytes":         {header(run, 1, 1, 1) + "\n" + `{"a":1}` + "\n" + sealLine(65536) + "\n", ""},
		"5,000 records and 16 seals":     {header(run, 1, 5000, 16) + "\n" + records(5000, `{"a":1}`) + records(16, sealLine(40)), ""},
		"a header that wraps the limits": {header(run, 9223372036854775807, 2, 0) + "\n" + records(2, `{"a":1}`), "batch_refused form"},
	} {
		limit := int64(mostBytes)
		if name == "over the bytes" {
			limit = int64(len(c.body)) - 1
		}
		_, err := ReadBatch([]byte(c.body), limit)
		if c.want == "" {
			require.NoError(t, err, name)
			continue
		}
		require.Error(t, err, name)
		require.Equal(t, c.want, reasonIn(err), name)
	}
}

func FuzzReadBatch(f *testing.F) {
	f.Add([]byte(header("r", 1, 1, 0) + "\n{}\n"))
	f.Add([]byte(header("r", 1, 1, 1) + "\n{}\n" + sealLine(8) + "\n"))
	f.Fuzz(func(t *testing.T, body []byte) {
		b, err := ReadBatch(body, 1<<20)
		if err != nil {
			return
		}
		if len(b.Records) == 0 || len(b.Records) > maxRecords || len(b.Seals) > maxSeals || b.First < 1 || b.Last() < b.First {
			t.Fatalf("a batch over its limits was read: %d records, %d seals, first %d", len(b.Records), len(b.Seals), b.First)
		}
		for _, r := range b.Records {
			if len(r) == 0 || len(r) > maxRecord || bytes.ContainsRune(r, '\n') {
				t.Fatal("a record is no line within its limit")
			}
		}
	})
}

// The number of the form of a batch is what its schema ends with.
func TestBatchForm_Number(t *testing.T) {
	require.Equal(t, "vor-batch/v"+strconv.Itoa(BatchForm), batchSchema)
}
