package app

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/authz"
)

// What each role may do: owner, admin, developer, reader, auditor.
func TestRoles(t *testing.T) {
	for permission, holds := range map[string][5]bool{
		"vor.senders.read":    {true, true, true, true},
		"vor.records.read":    {true, true, true, true},
		"vor.ledger.read":     {true, true, true, true},
		"vor.senders.write":   {true, true, false, false},
		"vor.content.read":    {true, true, false, false},
		"vor.export":          {true, true, false, false},
		"vor.records.confirm": {true, true, false, false},
		"vor.holds.write":     {true, true, false, false},
		"vor.reviews.write":   {true, true, false, false, true},
		"vor.alerts.write":    {true, true, false, false, false},
		"vor.records.delete":  {true, false, false, false},
		"vor.retention.write": {true, false, false, false},
		"vor.ledger.restore":  {true, false, false, false},
		"vor.ledger.keys":     {true, false, false, false},
		"vor.send":            {false, false, false, false},
	} {
		for i, role := range []string{"owner", "admin", "developer", "reader", "auditor"} {
			require.Equal(t, holds[i], authz.RoleHolds(role, permission), "%s %s", role, permission)
		}
	}
}
