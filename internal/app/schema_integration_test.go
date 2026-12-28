//go:build integration

package app

import (
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/rq"
)

// personal gives the columns that hold a person or a text that a person typed, by their names. A person stands in a table
// as a reference, in a column that ends in _ref.
func (s *setup) personal(t *testing.T) (columns, personal []string) {
	t.Helper()
	columns = s.read(t, `SELECT m.name || '.' || c.name FROM sqlite_master m, pragma_table_info(m.name) c`+
		` WHERE m.type = 'table' AND m.name LIKE 'vor\_%' ESCAPE '\' ORDER BY 1`)
	for _, column := range columns {
		// It holds the name of the file of a migration.
		if column == "vor_schema_migration.name" {
			continue
		}
		_, name, _ := strings.Cut(column, ".")
		if slices.Contains([]string{"owner_id", "user_id", "by", "reason", "name", "email", "text", "label"}, name) {
			personal = append(personal, column)
		}
	}
	return columns, personal
}

func TestMigrate_NoTableHoldsAPerson(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	columns, personal := s.personal(t)
	// The label leaves the table when the owner of the sender is erased.
	require.Equal(t, []string{"vor_sender_label.label"}, personal)
	for _, want := range []string{"vor_export.by_ref", "vor_sender.owner_ref", "vor_deletion.by_ref", "vor_deletion.said", "vor_deletion.note"} {
		require.Contains(t, columns, want)
	}
	s.migrate(t)
	again, _ := s.personal(t)
	require.Equal(t, columns, again)

	_, err := s.db.Exec(t.Context(), rq.Stmt{SQL: "CREATE TABLE vor_trial (id TEXT PRIMARY KEY, owner_id TEXT NOT NULL) STRICT"})
	require.NoError(t, err)
	_, personal = s.personal(t)
	require.Equal(t, []string{"vor_sender_label.label", "vor_trial.owner_id"}, personal, "the test finds one")
}
