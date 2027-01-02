package query

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/domain"
)

const package1 = "vxp_01kdhs8c4e2v7m9qxw3tzr5b6n"

// What is in a package decides who may ask for it, and who may fetch it.
func TestEvidence_WhoMayHaveIt(t *testing.T) {
	w := newWorld(t)
	c := &carried{}
	w.service.Exports = c
	sample := domain.Sample{Sender: w.anna.ID, Stream: run}
	plain := `{"from":"2027-01-01T00:00:00Z","to":"2027-01-10T00:00:00Z"`
	samples := plain + `,"samples":[{"sender":"` + w.anna.ID + `","stream":"` + run + `"}]`
	for name, is := range map[string]struct {
		rights []string
		body   string
		asked  domain.EvidenceAsked
		want   int
	}{
		"the lists":              {nil, plain, domain.EvidenceAsked{}, 202},
		"a sample, no grant":     {nil, samples, domain.EvidenceAsked{Samples: []domain.Sample{sample}}, 403},
		"a sample":               {[]string{"vor.content.read"}, samples, domain.EvidenceAsked{Samples: []domain.Sample{sample}}, 202},
		"identities, no grant":   {[]string{"vor.content.read"}, plain + `,"identities":true`, domain.EvidenceAsked{Identities: true}, 403},
		"identities":             {[]string{"vor.identity.read"}, plain + `,"identities":true`, domain.EvidenceAsked{Identities: true}, 202},
		"identities of a sample": {[]string{"vor.identity.read"}, samples + `,"identities":true`, domain.EvidenceAsked{Identities: true, Samples: []domain.Sample{sample}}, 403},
	} {
		before := len(c.evidence)
		token := w.auditor(ids.New("ses"), is.rights...)
		status, _, code := w.send(http.MethodPost, token, "/vor/v1/evidence", is.body+"}")
		require.Equal(t, is.want, status, "%s %s", name, code)
		require.Equal(t, is.want == 202, len(c.evidence) == before+1, name)

		c.one = domain.Export{ID: package1, State: domain.ExportReady, Evidence: &is.asked}
		want := 200
		if is.want == 403 {
			want = 403
		}
		status, _, code = w.get(token, "/vor/v1/evidence/"+package1)
		require.Equal(t, want, status, "%s %s", name, code)
	}
	status, _, _ := w.send(http.MethodPost, w.reader, "/vor/v1/evidence", plain+"}")
	require.Equal(t, 403, status, "a reader")
}

func TestEvidence_ThePeriod(t *testing.T) {
	w := newWorld(t)
	c := &carried{}
	w.service.Exports = c
	token := w.auditor(ids.New("ses"))
	for name, body := range map[string]string{
		"no end":          `{"from":"2027-01-01T00:00:00Z"}`,
		"no begin":        `{"to":"2027-01-01T00:00:00Z"}`,
		"the other way":   `{"from":"2027-01-02T00:00:00Z","to":"2027-01-01T00:00:00Z"}`,
		"not over yet":    `{"from":"2027-01-02T00:00:00Z","to":"2028-01-01T00:00:00Z"}`,
		"another member":  `{"from":"2027-01-01T00:00:00Z","to":"2027-01-02T00:00:00Z","why":"a"}`,
		"another of time": `{"from":"yesterday","to":"2027-01-02T00:00:00Z"}`,
	} {
		status, _, code := w.send(http.MethodPost, token, "/vor/v1/evidence", body)
		require.Equal(t, [2]any{400, "invalid_request"}, [2]any{status, code}, name)
	}
	require.Empty(t, c.evidence)
	status, answer, _ := w.send(http.MethodPost, token, "/vor/v1/evidence", `{"from":"2027-01-01T00:00:00Z","to":"2027-01-02T00:00:00Z"}`)
	require.Equal(t, 202, status)
	require.Equal(t, []any{"2027-01-01T00:00:00.000Z", false, []any{}}, []any{answer["from"], answer["identities"], answer["samples"]})
	require.NotContains(t, answer, "ledger")
}

// A package and an export have routes of their own, and neither gives out the other.
func TestEvidence_IsNoExport(t *testing.T) {
	w := newWorld(t)
	c := &carried{one: domain.Export{ID: package1, State: domain.ExportReady, Evidence: &domain.EvidenceAsked{Identities: true}}}
	w.service.Exports = c
	status, _, code := w.get(w.admin, "/vor/v1/exports/"+package1)
	require.Equal(t, [2]any{404, "export_not_found"}, [2]any{status, code})
	c.one.Evidence = nil
	status, _, code = w.get(w.auditor(ids.New("ses")), "/vor/v1/evidence/"+package1)
	require.Equal(t, [2]any{404, "export_not_found"}, [2]any{status, code})
}
