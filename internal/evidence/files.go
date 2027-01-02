package evidence

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/internal/ledger"
)

// The files of a package that are no list. The manifest lies beside the archive that holds all the others.
const (
	Archive  = "evidence.tar"
	Manifest = "manifest.json"
	Readme   = "README.txt"
	Who      = "who.jsonl"
	// Samples is the folder of the sampled streams.
	Samples = "samples/"
)

// Schema names the form of the manifest.
const Schema = "vor-package/v1"

// Holds tells whether the package has the block of this number.
func (b *Book) Holds(n int64) bool { return (n >= b.First && n <= b.Last) || b.Single[n] }

// File is a file of a package, with the SHA-384 of its bytes.
type File struct {
	Name  string `json:"name"`
	Hash  string `json:"sha384"`
	Bytes int64  `json:"bytes"`
}

// About is what a manifest says beside the names of the files.
type About struct {
	Origin, Tenant string
	From, To       int64
	Made           time.Time
	Files          []File
	// Head is the signed header of the newest block.
	Head []byte
}

func said(at int64) string { return time.UnixMicro(at).UTC().Format(time.RFC3339Nano) }

// WriteManifest gives the manifest. The files come in the order of their names.
func WriteManifest(a About) ([]byte, error) {
	files := slices.SortedFunc(slices.Values(a.Files), func(a, b File) int { return strings.Compare(a.Name, b.Name) })
	out, err := json.MarshalIndent(map[string]any{"schema": Schema, "origin": a.Origin, "tenant": a.Tenant,
		"period": map[string]string{"from": said(a.From), "to": said(a.To)}, "made_at": a.Made.UTC().Format(time.RFC3339Nano),
		"files": files, "head": base64.StdEncoding.EncodeToString(a.Head)}, "", "  ")
	return append(out, '\n'), err
}

// WriteWho gives the file of the openings, in the form that vor-verify reads.
func WriteWho(ref string, openings []record.Value) ([]byte, error) {
	var out bytes.Buffer
	for _, is := range openings {
		line, err := record.ObjectValue(text("ref", ref), record.Field("opening", is)).Canonical()
		if err != nil {
			return nil, err
		}
		out.Write(append(line, '\n'))
	}
	return out.Bytes(), nil
}

// WriteReadme says in plain words what each file shows, and what the package cannot show.
func WriteReadme(p Period, b *Book, identities bool, samples int) []byte {
	out := &bytes.Buffer{}
	say := func(form string, values ...any) { fmt.Fprintf(out, form+"\n", values...) }
	say("Vör sees only what was sent to it. A system that never sent is not in this package.")
	say("")
	say("This is evidence for the period from %s to %s.", said(p.From), said(p.To))
	say("")
	say("WHAT EACH FILE SHOWS")
	say("")
	for _, is := range [][2]string{
		{Opening, "what stood when the period began: the retention classes, the holds and the senders."},
		{"senders.jsonl", "every act on a sender: who enrolled, approved, moved or retired it, its new keys, and a second history that it showed."},
		{NotSending, "the senders that wait for approval, are retired, or were silent in the period."},
		{Coverage, "for each sender how many batches and records came, each long silence, each block that the ledger wrote while nothing came, and each block whose time was in doubt."},
		{"time.jsonl", "the checks of the clock, and the time stamps from outside."},
		{"retention.jsonl", "how long records are kept, and every change of it."},
		{"holds.jsonl", "what had to be kept, and when that ended."},
		{"access.jsonl", "who read what records say, and who took something out."},
		{Reviews, "who reviewed the logs, for what time and with what result, and the stretches that no review of everything covers."},
		{Failures, "each alert, with its begin and its end, and what somebody noted of it."},
		{"deletions.jsonl", "what was deleted or ended by age, by whom and why."},
		{"keys.jsonl", "the keys that sign the blocks."},
		{"settings.jsonl", "every change of a setting, and every version of the program."},
		{"checks.jsonl", "the daily checks of the whole store."},
		{"copies.jsonl", "the second copy of the store. It is empty while there is none."},
		{Other, "entries of a kind that this version has no file for."},
	} {
		say("- %s: %s", is[0], is[1])
	}
	say("- %s: the signed blocks from %d to %d without a gap, each block with new signing keys, and each block that a computed line names.", ledger.Folder, b.First, b.Last)
	if samples > 0 {
		say("- %s: the sampled streams, each with what its records say and with what the ledger says of it. Of a deleted stream there is only the second.", Samples)
	}
	if identities {
		say("- %s: who the references are. A reference that is not in it was erased.", Who)
	} else {
		say("People and keys are references (vp_...). This package does not say who they are.")
	}
	say("- %s, beside this archive: the SHA-384 of every file, and the newest signed header in base64. The ledger has an entry with the SHA-384 of the manifest.", Manifest)
	say("")
	say("HOW TO READ A LINE")
	say("")
	say("A line with \"block\" and \"entry_hash\" is an entry of the ledger: the hash is that of the entry in the block of this number.")
	say("A line with \"computed\" is no entry. Vör computed it from the blocks that it names, and the package holds them.")
	say("Times without letters are microseconds since 1970, UTC. The batches themselves and the names of new references have no line of their own: they are in the blocks.")
	say("In %s the lines \"class\" and \"hold\", in their order, are what \"state\" is the hash of, and the lines \"sender\" what \"senders\" is the hash of. docs/format.md of Vör says how.", Opening)
	if p.Silent > 0 {
		say("A sender counts as silent after %d days. That is the setting of today.", int64(p.Silent/(24*time.Hour)))
	} else {
		say("No silence is listed: the setting for it is off.")
	}
	say("")
	say("WHAT IS THE ORGANISATION'S OWN")
	say("")
	say("- The period and the sampled streams: somebody chose them.")
	say("- The time source: the organisation set where Vör takes the time from. Only a time stamp from outside is somebody else's word.")
	say("- The reviews: Vör keeps the word of the person who reviewed. It does not show that they looked.")
	return out.Bytes()
}
