package query

import (
	"net/http"
	"time"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/vor/internal/domain"
)

var (
	evidences = authz.Rule{Permission: "vor.evidence.read"}
	// identities is the permission to see who a reference is.
	identities = authz.Rule{Permission: "vor.identity.read"}
)

// mayHold tells whether the caller may have what is in a package: a sample is content, and the openings name people.
func mayHold(by credential.Caller, is domain.EvidenceAsked) error {
	if len(is.Samples) > 0 {
		if err := content.Decide(by); err != nil {
			return err
		}
	}
	if is.Identities {
		return identities.Decide(by)
	}
	return nil
}

func askEvidence(s *Service, w http.ResponseWriter, r *http.Request) error {
	if _, err := asked(r); err != nil {
		return err
	}
	if s.Exports == nil {
		return errs.New("store_unavailable", map[string]any{"store": "objects"})
	}
	var in struct {
		From       time.Time       `json:"from"`
		To         time.Time       `json:"to"`
		Samples    []domain.Sample `json:"samples"`
		Identities bool            `json:"identities"`
	}
	if err := httpx.Decode(r, &in, 0); err != nil {
		return err
	}
	switch {
	case in.From.UnixMicro() < 1:
		return httpx.Invalid("from")
	case !in.To.After(in.From) || in.To.After(s.Clock.Now()):
		return httpx.Invalid("to")
	}
	is := domain.EvidenceAsked{From: in.From.UnixMicro(), To: in.To.UnixMicro(), Samples: in.Samples, Identities: in.Identities}
	by := credential.From(r.Context())
	if err := mayHold(by, is); err != nil {
		return err
	}
	e, err := s.Exports.AskEvidence(r.Context(), by, is)
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusAccepted, exportOf(s, e, nil))
}

func oneEvidence(s *Service, w http.ResponseWriter, r *http.Request) error {
	if _, err := asked(r); err != nil {
		return err
	}
	if s.Exports == nil {
		return errs.New("store_unavailable", map[string]any{"store": "objects"})
	}
	e, files, err := s.Exports.One(r.Context(), r.PathValue("id"))
	if err != nil && e.ID == "" {
		return err
	}
	if e.Evidence == nil {
		return errs.New("export_not_found")
	}
	if err := mayHold(credential.From(r.Context()), *e.Evidence); err != nil {
		return err
	}
	if err != nil {
		return err
	}
	w.Header().Set("Cache-Control", "no-store")
	return httpx.JSON(w, http.StatusOK, exportOf(s, e, files))
}
