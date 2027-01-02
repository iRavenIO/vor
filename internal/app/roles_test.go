package app

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/credential"
)

// What each role may do: owner, admin, developer, reader, auditor.
func TestRoles(t *testing.T) {
	for permission, holds := range map[string][5]bool{
		"vor.senders.read":    {true, true, true, true, true},
		"vor.records.read":    {true, true, true, true, true},
		"vor.ledger.read":     {true, true, true, true, true},
		"vor.evidence.read":   {true, true, true, false, true},
		"vor.identity.read":   {true, true, false, false, false},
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

// The owner can let one auditor read content or see who a reference is. No other permission and no other role is given so.
func TestRoles_WhatOneAuditorMayHold(t *testing.T) {
	passes := func(role, permission string) bool {
		return authz.Rule{Permission: permission}.Decide(credential.Caller{Kind: credential.User, User: "usr_one", Role: role, Rights: []string{permission}}) == nil
	}
	require.True(t, passes("auditor", "vor.content.read"))
	require.True(t, passes("auditor", "vor.identity.read"))
	require.False(t, passes("auditor", "vor.export"))
	require.False(t, passes("auditor", "vor.holds.write"))
	require.False(t, passes("reader", "vor.content.read"))
}
