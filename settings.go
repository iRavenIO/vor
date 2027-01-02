// Package vor holds what the product declares at its root: its settings and its migrations.
package vor

import (
	"embed"

	"github.com/iRavenIO/odin/pkg/settings"
)

// Migrations is here because an embedded folder must lie below the file that embeds it.
//
//go:embed migrations/*.sql migrations/clickhouse/*.sql
var Migrations embed.FS

// Forms is the list of every form that this version stores.
//
//go:embed forms.txt
var Forms []byte

// serviceKey is the name of the setting that holds Vör's key for Heimdall.
const serviceKey = "vor.heimdall.service_key"

// ServiceKey is the name of the setting that holds Vör's key for Heimdall.
func ServiceKey() string { return serviceKey }

// Settings declares the settings of Vör.
func Settings() *settings.Set {
	number := func(name string, def int, low, high float64) settings.Def {
		return settings.Def{Name: name, Type: "number", Default: def, Min: &low, Max: &high, WriteRole: "admin"}
	}
	owners := func(d settings.Def) settings.Def {
		d.WriteRole = "owner"
		return d
	}
	return settings.Declare("vor", []settings.Def{
		{Name: "vor.senders.auto_approve", Type: "bool", Default: false, WriteRole: "admin"},
		number("vor.senders.silent_days", 14, 1, 365),
		number("vor.ingest.max_batch_mb", 8, 1, 32),
		number("vor.ingest.max_waiting_mb", 256, 16, 4096),
		number("vor.ingest.max_waiting_sender_mb", 1024, 64, 16384),
		number("vor.ledger.block_ms", 1000, 200, 10000),
		number("vor.check.hours", 24, 1, 168),
		// How long copies are kept decides how long deleted content can come back, so it is the owner's. Each change of it is
		// an entry of the ledger.
		owners(number("vor.backup.keep_days", 35, 1, 3650)),
		// Whether a deletion of a stream needs a second person. Only the owner changes it.
		{Name: "vor.delete.two_person", Type: "bool", Default: false, WriteRole: "owner"},
		// How many days before it counts a change of a retention class, or a move of a sender to another one, is in the ledger.
		owners(number("vor.retention.delay_days", 7, 1, 90)),
		// How long the text of a note is kept beside the chain. 0 keeps it. Only the owner removes a note, so this is theirs.
		owners(number("vor.notes.keep_days", 3650, 0, 36500)),
		// The time servers that the clock of ingest is held against, by their full names. None: nothing is known of the clock.
		{Name: "vor.time.sources", Type: "list", Default: []string{}, MaxItems: 4, WriteRole: "admin"},
		number("vor.time.max_offset_ms", 1000, 10, 60000),
		// The authority outside that stamps the blocks (RFC 3161), by its https address. Empty: nothing is stamped. Whom the
		// ledger asks for its time, and whose certificates it trusts for that, is the owner's.
		{Name: "vor.time.tsa_url", Type: "text", Default: "", Format: "url", WriteRole: "owner"},
		// The certificates of that authority: each item is one as PEM, or "sha384:" and the hash of one that comes with the
		// tokens. A token counts only when its signer is one of them or under one.
		{Name: "vor.time.tsa_certs", Type: "list", Default: []string{}, MaxItems: 8, WriteRole: "owner"},
		number("vor.time.stamp_minutes", 60, 5, 1440),
		number("vor.export.keep_hours", 24, 1, 168),
		// After how many days without a review of everything somebody is told. 0: never.
		number("vor.review.every_days", 0, 0, 365),
		// The bucket of what is written once. Empty is the bucket of the installation. Another bucket is another ledger, so
		// this is the owner's.
		{Name: "vor.store.sealed_bucket", Type: "text", Default: "", WriteRole: "owner"},
		// The key with which Vör asks Heimdall for the name of a person or a key, when it makes an opening. Without it an
		// opening has no name.
		{Name: serviceKey, Type: "secret", WriteRole: "owner"},
	}).
		// The ledger lives in the object store, its index in the trace store.
		Needs("object_store", "trace_store")
}
