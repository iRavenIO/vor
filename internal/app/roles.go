package app

import (
	"slices"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/vor/internal/domain"
)

func init() {
	for role, permissions := range rolePermissions() {
		authz.RegisterRole(role, permissions...)
	}
	authz.RegisterGrant(domain.RoleAuditor, auditorGrants...)
}

// auditorGrants are what the owner may let one auditor do beside the role.
var auditorGrants = []string{"vor.content.read", "vor.identity.read"}

// rolePermissions says what each role may do.
func rolePermissions() map[string][]string {
	reader := []string{"vor.senders.read", "vor.records.read", "vor.ledger.read"}
	admin := append(slices.Clone(reader), "vor.senders.write", "vor.content.read", "vor.export", "vor.records.confirm", "vor.holds.write", "vor.reviews.write", "vor.alerts.write")
	owner := append(slices.Clone(admin), "vor.records.delete", "vor.ledger.restore", "vor.ledger.keys", "vor.retention.write")
	// An auditor reads what a reader reads, and writes nothing but a review.
	auditor := append(slices.Clone(reader), "vor.reviews.write")
	return map[string][]string{domain.RoleAuditor: auditor, "reader": reader, "developer": reader, "admin": admin, "owner": owner}
}
