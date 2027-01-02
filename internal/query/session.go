package query

import (
	"context"
	"time"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/vor/internal/domain"
)

// sessionLife is how long a session is remembered. No session of Heimdall lasts longer than 365 days.
const sessionLife = 366 * 24 * time.Hour

// Sessions remembers the sessions that the ledger has an entry of. A cache.Client is one.
type Sessions interface {
	Get(ctx context.Context, key string) (string, bool, error)
	Set(ctx context.Context, key, value string, life time.Duration) error
}

// session has the ledger say that an auditor began a session, before the first answer of it. Anybody else passes. Two
// first requests at the same time may give two entries, and a cache that lost its state gives one more: an entry too
// many is no harm, and none at all would be.
func (s *Service) session(ctx context.Context, by credential.Caller) error {
	if by.Role != domain.RoleAuditor {
		return nil
	}
	away := func() error {
		logx.Event(ctx, "query.trace_unavailable", logx.ErrorKind("cache"))
		return errs.New("trace_unavailable")
	}
	if s.Sessions == nil || by.Session == "" {
		return away()
	}
	key := cache.Key("vor", "audit", "session", by.Session)
	_, known, err := s.Sessions.Get(ctx, key)
	if err != nil {
		return away()
	}
	if known {
		return nil
	}
	if err := s.trace(ctx, by, domain.AccessNote{What: domain.AccessSession}); err != nil {
		return err
	}
	if err := s.Sessions.Set(ctx, key, "1", sessionLife); err != nil {
		return away()
	}
	return nil
}
