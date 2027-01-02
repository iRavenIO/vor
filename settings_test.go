package vor

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/settings"
)

func TestSettings_AWrongValueIsRefused(t *testing.T) {
	all := Settings().Defs()
	// Declare judges a default by the rule for a value.
	refused := func(d settings.Def, value any) {
		t.Helper()
		d.Default = value
		require.Panics(t, func() { settings.Declare("vor", []settings.Def{d}) }, "%s %v", d.Name, value)
	}
	taken := func(d settings.Def, value any) {
		t.Helper()
		d.Default = value
		require.NotPanics(t, func() { settings.Declare("vor", []settings.Def{d}) }, "%s %v", d.Name, value)
	}
	numbers := map[string][3]int{
		"vor.senders.silent_days":          {1, 365, 14},
		"vor.ingest.max_batch_mb":          {1, 32, 8},
		"vor.ingest.max_waiting_mb":        {16, 4096, 256},
		"vor.ingest.max_waiting_sender_mb": {64, 16384, 1024},
		"vor.ledger.block_ms":              {200, 10000, 1000},
		"vor.check.hours":                  {1, 168, 24},
		"vor.backup.keep_days":             {1, 3650, 35},
		"vor.retention.delay_days":         {1, 90, 7},
		"vor.notes.keep_days":              {0, 36500, 3650},
		"vor.time.max_offset_ms":           {10, 60000, 1000},
		"vor.export.keep_hours":            {1, 168, 24},
		"vor.time.stamp_minutes":           {5, 1440, 60},
		"vor.review.every_days":            {0, 365, 0},
	}
	for name, n := range numbers {
		d, ok := all[name]
		require.True(t, ok, name)
		require.Equal(t, n[2], d.Default, name)
		// How long copies are kept is the owner's: an administrator cannot change it.
		role := "admin"
		if name == "vor.backup.keep_days" || name == "vor.retention.delay_days" || name == "vor.notes.keep_days" {
			role = "owner"
		}
		require.Equal(t, role, d.WriteRole, name)
		taken(d, n[0])
		taken(d, n[1])
		refused(d, n[0]-1)
		refused(d, n[1]+1)
		refused(d, "1")
	}
	d := all["vor.senders.auto_approve"]
	require.Equal(t, false, d.Default)
	taken(d, true)
	refused(d, 1)
	d = all["vor.delete.two_person"]
	require.Equal(t, false, d.Default)
	require.Equal(t, "owner", d.WriteRole)
	taken(d, true)
	refused(d, 1)
	d = all["vor.store.sealed_bucket"]
	require.Equal(t, "", d.Default)
	require.Equal(t, "owner", d.WriteRole)
	taken(d, "ledger")
	refused(d, 1)
	d = all["vor.time.sources"]
	require.Equal(t, []string{}, d.Default)
	require.Equal(t, 4, d.MaxItems)
	require.Equal(t, "admin", d.WriteRole)
	taken(d, []string{"time.example.org"})
	refused(d, "time.example.org")
	// The key for Heimdall is a secret that only the owner writes, so no answer of the settings shows it.
	d = all[ServiceKey()]
	require.Equal(t, "secret", d.Type)
	require.Equal(t, "owner", d.WriteRole)
	require.Nil(t, d.Default)
	// Whom the ledger asks for its time is the owner's, and off until the owner says so.
	d = all["vor.time.tsa_url"]
	require.Equal(t, "", d.Default)
	require.Equal(t, "url", d.Format)
	require.Equal(t, "owner", d.WriteRole)
	refused(d, 1)
	d = all["vor.time.tsa_certs"]
	require.Equal(t, []string{}, d.Default)
	require.Equal(t, 8, d.MaxItems)
	require.Equal(t, "owner", d.WriteRole)
	taken(d, []string{"sha384:00"})
	refused(d, "sha384:00")
	own := 0
	for name := range all {
		if len(name) > 4 && name[:4] == "vor." {
			own++
		}
	}
	require.Equal(t, len(numbers)+7, own)
}
