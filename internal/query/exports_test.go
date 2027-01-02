package query

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/vor/internal/domain"
)

func init() {
	errs.Register("export_not_ready", 409, "The files of the export are not ready yet.")
	errs.Register("export_not_found", 404, "There is no such export.")
}

// carried is the export service, in memory.
type carried struct {
	asked    []string
	by       []credential.Caller
	one      domain.Export
	files    []ExportFile
	evidence []domain.EvidenceAsked
	err      error
}

func (c *carried) AskEvidence(_ context.Context, _ credential.Caller, asked domain.EvidenceAsked) (domain.Export, error) {
	c.evidence = append(c.evidence, asked)
	return domain.Export{ID: "vxp_0000000000000000000000000e", State: domain.ExportPending, Evidence: &asked}, nil
}

func (c *carried) Ask(_ context.Context, by credential.Caller, sender, stream string, whole bool) (domain.Export, error) {
	c.by = append(c.by, by)
	if whole {
		c.asked = append(c.asked, "ledger")
		return domain.Export{ID: "vxp_one", State: domain.ExportPending, Asked: at / 1000}, c.err
	}
	c.asked = append(c.asked, sender+" "+stream)
	return domain.Export{ID: "vxp_one", State: domain.ExportPending, Sender: sender, Device: deviceOne, Stream: stream, Asked: at / 1000}, c.err
}

func (c *carried) One(context.Context, string) (domain.Export, []ExportFile, error) {
	return c.one, c.files, c.err
}

func (c *carried) RemoveAt(e domain.Export) int64 { return e.Asked + 24*3600*1000 }

func TestExports_AskAndFetch(t *testing.T) {
	w := newWorld(t)
	c := &carried{}
	w.service.Exports = c
	carrier := w.issuer.Token(t, map[string]any{"role": "carrier"})
	body := `{"sender":"` + w.anna.ID + `","stream":"` + run + `"}`

	// A run is content: who may export and may not read content cannot take it out. Nor can a reader.
	for name, token := range map[string]string{"carrier": carrier, "reader": w.reader, "guest": w.guest} {
		status, _, code := w.send(http.MethodPost, token, "/vor/v1/exports", body)
		require.Equal(t, [2]any{403, "forbidden"}, [2]any{status, code}, name)
	}
	status, _, _ := w.send(http.MethodPost, "no token", "/vor/v1/exports", body)
	require.Equal(t, 401, status)
	require.Empty(t, c.asked)

	status, answer, _ := w.send(http.MethodPost, w.admin, "/vor/v1/exports", body)
	require.Equal(t, 202, status, "%v", answer)
	require.Equal(t, map[string]any{"id": "vxp_one", "state": "pending", "sender": w.anna.ID, "device_id": deviceOne, "stream": run,
		"asked_at": "2027-01-15T08:00:00.000Z", "remove_at": "2027-01-16T08:00:00.000Z"}, answer)
	status, answer, _ = w.send(http.MethodPost, w.admin, "/vor/v1/exports", `{"ledger":true}`)
	require.Equal(t, 202, status)
	require.Equal(t, true, answer["ledger"])
	require.NotContains(t, answer, "sender")
	require.Equal(t, []string{w.anna.ID + " " + run, "ledger"}, c.asked)
	require.Equal(t, "admin", c.by[0].Role)

	// What is no request for an export.
	for body, field := range map[string]string{
		`{}`:               "sender",
		`{"sender":"a"}`:   "stream",
		`{"stream":"a"}`:   "sender",
		`{"ledger":false}`: "ledger",
		`{"ledger":true,"sender":"` + w.anna.ID + `"}`: "ledger",
		`{"ledger":true,"stream":"` + run + `"}`:       "ledger",
	} {
		status, answer, code := w.send(http.MethodPost, w.admin, "/vor/v1/exports", body)
		require.Equal(t, [2]any{400, "invalid_request"}, [2]any{status, code}, body)
		require.Equal(t, field, answer["field"], body)
	}
	for _, body := range []string{`{"sender":"a","stream":"b","more":1}`, `[]`, `{`} {
		status, _, code := w.send(http.MethodPost, w.admin, "/vor/v1/exports", body)
		require.Equal(t, [2]any{400, "invalid_request"}, [2]any{status, code}, body)
	}
	status, answer, code := w.send(http.MethodPost, w.admin, "/vor/v1/exports?fast=true", body)
	require.Equal(t, [2]any{400, "invalid_request"}, [2]any{status, code})
	require.Equal(t, "fast", answer["field"])
	require.Len(t, c.asked, 2)

	// Fetching: a ready export has its files with their addresses, and who asked as a reference.
	c.one = domain.Export{ID: "vxp_one", State: domain.ExportReady, Sender: w.anna.ID, Device: deviceOne, Stream: run, By: "vp_anna", Block: 9,
		Asked: at / 1000}
	c.files = []ExportFile{{ExportFile: domain.ExportFile{Name: run + ".jsonl", Key: "export/vxp_one/a", Hash: "sha384:aa", Bytes: 7}, URL: "https://objects.example/a"}}
	status, answer, _ = w.get(carrier, "/vor/v1/exports/vxp_one")
	require.Equal(t, 200, status)
	require.Equal(t, map[string]any{"id": "vxp_one", "state": "ready", "sender": w.anna.ID, "device_id": deviceOne, "stream": run,
		"asked_at": "2027-01-15T08:00:00.000Z", "remove_at": "2027-01-16T08:00:00.000Z", "by": "vp_anna", "block": 9.0,
		"files": []any{map[string]any{"name": run + ".jsonl", "sha384": "sha384:aa", "bytes": 7.0, "url": "https://objects.example/a"}}}, answer)
	// The place of a file in the store is nobody's business.
	require.NotContains(t, answer["files"].([]any)[0], "key")
	status, _, code = w.get(w.reader, "/vor/v1/exports/vxp_one")
	require.Equal(t, [2]any{403, "forbidden"}, [2]any{status, code})
	status, answer, code = w.get(carrier, "/vor/v1/exports/vxp_one?wait=true")
	require.Equal(t, [2]any{400, "invalid_request"}, [2]any{status, code})
	require.Equal(t, "wait", answer["field"])

	// A removed one is shown without files, and one that is not ready is a conflict.
	c.one.State, c.files = domain.ExportRemoved, nil
	status, answer, _ = w.get(carrier, "/vor/v1/exports/vxp_one")
	require.Equal(t, 200, status)
	require.Equal(t, "removed", answer["state"])
	require.NotContains(t, answer, "files")
	require.NotContains(t, answer, "by")
	c.err = errs.New("export_not_ready", map[string]any{"state": "made"})
	status, answer, code = w.get(carrier, "/vor/v1/exports/vxp_one")
	require.Equal(t, [2]any{409, "export_not_ready"}, [2]any{status, code})
	require.Equal(t, "made", answer["state"])

	// Without the service of the exports the routes say that a store is away.
	w.service.Exports = nil
	status, _, code = w.get(carrier, "/vor/v1/exports/vxp_one")
	require.Equal(t, [2]any{503, "store_unavailable"}, [2]any{status, code})
	status, _, code = w.send(http.MethodPost, w.admin, "/vor/v1/exports", body)
	require.Equal(t, [2]any{503, "store_unavailable"}, [2]any{status, code})
}
