package app

import (
	"slices"

	"github.com/iRavenIO/odin/pkg/authz"
)

func init() {
	for role, permissions := range rolePermissions() {
		authz.RegisterRole(role, permissions...)
	}
}

// rolePermissions says what each role may do.
func rolePermissions() map[string][]string {
	reader := []string{"vor.senders.read", "vor.records.read", "vor.ledger.read"}
	admin := append(slices.Clone(reader), "vor.senders.write", "vor.content.read", "vor.export", "vor.records.confirm", "vor.holds.write", "vor.reviews.write", "vor.alerts.write")
	owner := append(slices.Clone(admin), "vor.records.delete", "vor.ledger.restore", "vor.ledger.keys", "vor.retention.write")
	// What else an auditor may do comes with the rules of that role.
	auditor := []string{"vor.reviews.write"}
	return map[string][]string{"auditor": auditor, "reader": reader, "developer": reader, "admin": admin, "owner": owner}
}
