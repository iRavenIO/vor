package ledger

import (
	"encoding/base64"
	"maps"
	"regexp"
	"slices"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/clock"
	"github.com/iRavenIO/vor/internal/domain"
)

// form is the type of a member. No form takes a text that a person typed: what is in the ledger can never be taken out.
type form interface {
	fits(v record.Value) bool
}

type (
	// words is a closed list of words.
	words []string
	// whole is a whole number, 0 or more.
	whole struct{}
	// hashed is "sha384:" and 96 hex characters.
	hashed struct{}
	// encoded is base64 of a key, a signed statement or a token. It cannot tell what the bytes are: who gives a member
	// this form answers for that.
	encoded struct{}
	// signed is a whole number of either sign.
	signed struct{}
	// host is the name of a host: labels of small letters, digits and hyphens. It is a word of a setting, not a text.
	host struct{}
	// list is a list of one form.
	list struct{ of form }
	// object has exactly these members, but for the ones that may be absent.
	object map[string]member
)

type member struct {
	form
	optional bool
}

// leastEncoded is the shortest thing that is given in base64. A short word can look like base64.
const leastEncoded = 32

func (w words) fits(v record.Value) bool {
	text, ok := v.Text()
	return ok && slices.Contains(w, text)
}

func (whole) fits(v record.Value) bool {
	n, ok := v.Whole()
	return ok && n >= 0
}

func (signed) fits(v record.Value) bool {
	_, ok := v.Whole()
	return ok
}

func (host) fits(v record.Value) bool {
	text, ok := v.Text()
	return ok && clock.IsHost(text)
}

func (hashed) fits(v record.Value) bool {
	text, _ := v.Text()
	_, ok := record.ParseHash(text)
	return ok
}

func (encoded) fits(v record.Value) bool {
	text, _ := v.Text()
	b, err := base64.StdEncoding.DecodeString(text)
	return err == nil && len(b) >= leastEncoded && base64.StdEncoding.EncodeToString(b) == text
}

func (l list) fits(v record.Value) bool {
	return v.Kind() == record.Array && !slices.ContainsFunc(v.Items(), func(i record.Value) bool { return !l.of.fits(i) })
}

func (o object) fits(v record.Value) bool {
	if v.Kind() != record.Object {
		return false
	}
	there := map[string]bool{}
	for _, m := range v.Members() {
		if known, ok := o[m.Name]; !ok || !known.fits(m.Value) {
			return false
		}
		there[m.Name] = true
	}
	for name, m := range o {
		if !m.optional && !there[name] {
			return false
		}
	}
	return true
}

// device is the id that a device made for itself: a UUID in lower case.
type device struct{}

var deviceForm = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

func (device) fits(v record.Value) bool {
	text, ok := v.Text()
	return ok && deviceForm.MatchString(text)
}

// stream is the id of a run, or the name of the installation log.
type stream struct{}

func (stream) fits(v record.Value) bool {
	text, ok := v.Text()
	return ok && (text == record.StreamInstall || record.IsRunID(text))
}

// objectName is the name of an object in the store that Vör made from ids and numbers.
type objectName struct{ *regexp.Regexp }

const streamFolder = `/[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}/(?:install|run_[0-9A-Z]{26})/`

var (
	segmentName = objectName{regexp.MustCompile(`^seg` + streamFolder + `[0-9]{12}-[0-9]{12}-[0-9a-f]{16}\.seg$`)}
	keyName     = objectName{regexp.MustCompile(`^key` + streamFolder + `[0-9]{6}\.key$`)}
	forkName    = objectName{regexp.MustCompile(`^fork` + streamFolder + `[0-9]{12}-[0-9a-f]{16}\.seg$`)}
)

func (o objectName) fits(v record.Value) bool {
	text, ok := v.Text()
	return ok && o.MatchString(text)
}

// flag is there and true, or not there.
type flag struct{}

func (flag) fits(v record.Value) bool {
	is, ok := v.Bool()
	return ok && is
}

// id is an id made by a machine, or a reference: the prefix that the member expects, and a ULID.
type id string

func (p id) fits(v record.Value) bool {
	text, ok := v.Text()
	return ok && ids.Valid(text, string(p))
}

// actor is who did something: a person or a key by its reference, and the person that a key acted for; or Vör itself.
var actor = object{
	"kind": {form: words{"person", "key", "system"}},
	"ref":  {form: id("vp"), optional: true},
	"for":  {form: id("vp"), optional: true},
}

// className is the name of a retention class: one short word that the owner chooses, and the only such text in the ledger.
type className struct{}

var classForm = regexp.MustCompile(`^[a-z0-9-]{1,32}$`)

func (className) fits(v record.Value) bool {
	text, ok := v.Text()
	return ok && classForm.MatchString(text)
}

// settingValue is a number, also for yes (1) and no (0), or the hash of what is no number.
type settingValue struct{}

func (settingValue) fits(v record.Value) bool { return whole{}.fits(v) || hashed{}.fits(v) }

// version is the version of a release: three numbers, and what a build adds to them.
type version struct{}

var versionForm = regexp.MustCompile(`^v?[0-9]{1,6}(\.[0-9]{1,6}){2}([.+-][0-9A-Za-z.+-]{1,40})?$`)

func (version) fits(v record.Value) bool {
	text, ok := v.Text()
	return ok && versionForm.MatchString(text)
}

// publicKeys are public keys in full, each with its digest.
var publicKeys = list{object{
	"alg":        {form: words{record.AlgMLDSA87, record.AlgECDSAP384}},
	"key_id":     {form: hashed{}},
	"public_key": {form: encoded{}},
}}

// kinds are the entries that this version writes, each with the form of every member.
var kinds = map[string]object{
	kindEpoch: {
		"kind":     {form: words{kindEpoch}},
		"reason":   {form: words{"first", reasonRestored, Changed, Stolen, Lost}},
		"from":     {form: whole{}},
		"previous": {form: list{hashed{}}},
		"keys":     {form: publicKeys},
		// Each but the first has who did it. An accepted restore has these too: the later heads that were known, and the objects that stand
		// right before this block and are no blocks. digest is the SHA-384 hash of the bytes of such an object.
		"by":      {form: actor, optional: true},
		"behind":  {form: list{object{"epoch": {form: whole{}}, "n": {form: whole{}}, "hash": {form: hashed{}}}}, optional: true},
		"skipped": {form: list{object{"n": {form: whole{}}, "digest": {form: hashed{}}}}, optional: true},
	},
	kindIdle: {"kind": {form: words{kindIdle}}},
	KindPerson: {
		"kind":   {form: words{KindPerson}},
		"ref":    {form: id("vp")},
		"commit": {form: hashed{}},
	},
	// Which members an act has is for package ingest to ask.
	KindSender: {
		"kind":      {form: words{KindSender}},
		"act":       {form: words{"enrolled", "approved", "retired", "linked", "classed", "forked", "keys-changed"}},
		"id":        {form: id("snd")},
		"device_id": {form: device{}},
		"by":        {form: actor},
		"owner":     {form: id("vp"), optional: true},
		"sort":      {form: words{"device", "core", "service", "collector"}, optional: true},
		"keys":      {form: publicKeys, optional: true},
		// The statement has no member but those that package domain takes.
		"statement": {form: encoded{}, optional: true},
		"class":     {form: className{}, optional: true},
		// The time from which another class counts. Without it the act classed takes back a move that waits.
		"from":     {form: whole{}, optional: true},
		"second":   {form: actor, optional: true},
		"previous": {form: id("snd"), optional: true},
		"said":     {form: hashed{}, optional: true},
		"note":     {form: id("vnt"), optional: true},
	},
	// That it follows the one before it is for package ingest to ask.
	KindSegment: {
		"kind":        {form: words{KindSegment}},
		"device_id":   {form: device{}},
		"stream":      {form: stream{}},
		"first":       {form: whole{}},
		"last":        {form: whole{}},
		"head":        {form: hashed{}},
		"object":      {form: segmentName},
		"object_hash": {form: hashed{}},
		"plain_hash":  {form: hashed{}},
		"key":         {form: keyName},
		"seal_seq":    {form: whole{}},
		"seal_ts":     {form: whole{}},
		// The seal says a time that is far ahead of that of Vör.
		"ahead": {form: flag{}, optional: true},
		// It is left out for the class default.
		"class": {form: className{}, optional: true},
	},
	// A sender showed, under a seal, another record for a place that is held. The object holds what it showed. That the
	// place is held, and with that hash, is for package ingest to ask.
	KindFork: {
		"kind":      {form: words{KindFork}},
		"device_id": {form: device{}},
		"stream":    {form: stream{}},
		"seq":       {form: whole{}},
		"held":      {form: hashed{}},
		"seen":      {form: hashed{}},
		"object":    {form: forkName},
	},
	// What the clock of this copy was worth against the sources of time: the ones that answered, at most four.
	KindClock: {
		"kind":  {form: words{KindClock}},
		"state": {form: words{clock.Synced, clock.Off, clock.Unknown}},
		"sources": {form: list{object{
			"name":      {form: host{}},
			"offset_us": {form: signed{}},
		}}},
	},
	// A token of an authority outside, over the hash of block n of an epoch: the value that the next block holds as prev.
	// tsa is the SHA-384 hash of the certificate that signed it.
	KindTimestamp: {
		"kind":  {form: words{KindTimestamp}},
		"epoch": {form: whole{}},
		"n":     {form: whole{}},
		"hash":  {form: hashed{}},
		"form":  {form: words{"rfc3161"}},
		"token": {form: encoded{}},
		"tsa":   {form: hashed{}},
	},
	// Somebody took a run out, or without device_id and stream the whole ledger. file_sha384 is the SHA-384 hash of the
	// file that was made: of the run file, or of the copy of the ledger.
	KindExport: {
		"kind":        {form: words{KindExport}},
		"id":          {form: id("vxp")},
		"device_id":   {form: device{}, optional: true},
		"stream":      {form: stream{}, optional: true},
		"file_sha384": {form: hashed{}},
		// The files say who the references in them are.
		"identities": {form: flag{}, optional: true},
		"by":         {form: actor},
	},
	// Somebody read: what the records from to to say, or with verify what a check of a run in place found. Or somebody took
	// a run out, or with copy the whole ledger. The names of the one who read lie beside the chain, as for every act.
	KindAccess: {
		"kind": {form: words{KindAccess}},
		"id":   {form: id("vac")},
		"what": {form: words{domain.AccessContent, domain.AccessExport, domain.AccessIdentity, domain.AccessCopy, domain.AccessVerify,
			domain.AccessSession}},
		"device_id": {form: device{}, optional: true},
		"stream":    {form: stream{}, optional: true},
		"from":      {form: whole{}, optional: true},
		"to":        {form: whole{}, optional: true},
		"by":        {form: actor},
		"as":        {form: words{domain.AsMember, domain.AsAuditor}},
	},
	// Somebody reviewed what was logged between from and to, in microseconds: of a stream, of a sender, or of everything. The
	// words lie beside the chain, and said is their hash.
	KindReview: {
		"kind":      {form: words{KindReview}},
		"scope":     {form: words{domain.ReviewStream, domain.ReviewSender, domain.ReviewTenant}},
		"device_id": {form: device{}, optional: true},
		"stream":    {form: stream{}, optional: true},
		"from":      {form: whole{}},
		"to":        {form: whole{}},
		"result":    {form: words{domain.ReviewClean, domain.ReviewFindings}},
		"said":      {form: hashed{}},
		"note":      {form: id("vnt")},
		"by":        {form: actor},
	},
	// Somebody asked that the person behind ref is erased. What a hold or a floor keeps ends later, and this entry is how Vör
	// remembers it. said is the hash of why, and note the text beside the chain.
	KindErasure: {
		"kind":   {form: words{KindErasure}},
		"ref":    {form: id("vp")},
		"said":   {form: hashed{}},
		"note":   {form: id("vnt")},
		"by":     {form: actor},
		"second": {form: actor, optional: true},
	},
	// The records first to last of a stream ended: the data keys that their segments name are destroyed, and nobody reads
	// them again. head is the hash of record last. said is the hash of why, and note the text beside the chain. That the
	// stream stands there is for package ingest to ask. One that names a note and no stream ends the note: its object is
	// removed, and what the entry of the note says of it stays. One that names a ref ends the opening of that person.
	KindTombstone: {
		"kind":      {form: words{KindTombstone}},
		"device_id": {form: device{}, optional: true},
		"stream":    {form: stream{}, optional: true},
		"first":     {form: whole{}, optional: true},
		"last":      {form: whole{}, optional: true},
		"head":      {form: hashed{}, optional: true},
		"cause":     {form: words{"request", "retention", "erasure"}},
		"by":        {form: actor},
		// Who confirmed it, where the installation asks for two persons.
		"second": {form: actor, optional: true},
		"said":   {form: hashed{}, optional: true},
		"note":   {form: id("vnt"), optional: true},
		"ref":    {form: id("vp"), optional: true},
	},
	// A change of a class counts from the time from. state is the digest of the classes and the holds after the entry.
	KindRetention: {
		"kind":     {form: words{KindRetention}},
		"class":    {form: className{}},
		"min_days": {form: whole{}},
		"max_days": {form: whole{}, optional: true},
		"ground":   {form: words{"law", "claims", "policy"}},
		"from":     {form: whole{}},
		"state":    {form: hashed{}},
		"by":       {form: actor},
		"second":   {form: actor, optional: true},
	},
	// It names the change by its class and its from.
	KindWithdrawn: {
		"kind":  {form: words{KindWithdrawn}},
		"class": {form: className{}},
		"from":  {form: whole{}},
		"state": {form: hashed{}},
		"by":    {form: actor},
	},
	// Nothing in the scope of a hold is deleted until its release. state is the digest of the classes and the holds after the
	// entry. Which of the members a scope needs is for package ingest to ask.
	KindHold: {
		"kind":      {form: words{KindHold}},
		"id":        {form: id("vh")},
		"scope":     {form: words{"stream", "sender", "person", "tenant"}},
		"device_id": {form: device{}, optional: true},
		"stream":    {form: stream{}, optional: true},
		"ref":       {form: id("vp"), optional: true},
		"said":      {form: hashed{}},
		"note":      {form: id("vnt")},
		"state":     {form: hashed{}},
		"by":        {form: actor},
	},
	KindRelease: {
		"kind":  {form: words{KindRelease}},
		"hold":  {form: id("vh")},
		"said":  {form: hashed{}},
		"note":  {form: id("vnt")},
		"state": {form: hashed{}},
		"by":    {form: actor},
	},
	// The whole store was checked up to the block through, and so many objects were damaged or missing. The state is the one of
	// the classes and the holds.
	KindChecked: {
		"kind":    {form: words{KindChecked}},
		"through": {form: whole{}},
		"faults":  {form: whole{}},
		"state":   {form: hashed{}},
	},
	// Another version began to write. forms is the SHA-384 hash of its list of forms.
	KindWriter: {
		"kind":    {form: words{KindWriter}},
		"version": {form: version{}},
		"forms":   {form: hashed{}},
	},
	// An alert rose or ended. Or somebody said, in words that lie beside the chain, what the cause was and what was done: that
	// entry has no state.
	KindAlert: {
		"kind":  {form: words{KindAlert}},
		"key":   {form: words(AlertKeys)},
		"state": {form: words{AlertRaised, AlertCleared}, optional: true},
		"said":  {form: hashed{}, optional: true},
		"note":  {form: id("vnt"), optional: true},
		"by":    {form: actor, optional: true},
	},
	KindSetting: {
		"kind": {form: words{KindSetting}},
		"name": {form: words(Settings)},
		"old":  {form: settingValue{}},
		"new":  {form: settingValue{}},
		"by":   {form: actor},
	},
}

// Settings are the settings whose changes are entries: every one of Vör. The list is closed: a name is a word of it, never a
// text.
var Settings = []string{"vor.backup.keep_days", "vor.check.hours", "vor.delete.two_person", "vor.export.keep_hours",
	"vor.heimdall.service_key", "vor.ingest.max_batch_mb", "vor.ingest.max_waiting_mb", "vor.ingest.max_waiting_sender_mb",
	"vor.ledger.block_ms", "vor.notes.keep_days", "vor.retention.delay_days", "vor.review.every_days", "vor.senders.auto_approve",
	"vor.senders.silent_days", "vor.store.sealed_bucket", "vor.time.max_offset_ms", "vor.time.sources", "vor.time.stamp_minutes",
	"vor.time.tsa_certs", "vor.time.tsa_url"}

// AlertKeys are the alerts of Vör. This list is closed too.
var AlertKeys = []string{"vor.check.failed", "vor.clock.off", "vor.clock.unknown", "vor.index.behind", "vor.ingest.refusing", "vor.ledger.behind",
	"vor.ledger.damaged", "vor.ledger.unreadable", "vor.persons.differ", "vor.persons.missing", "vor.retention.pending",
	"vor.review.due", "vor.run.outside_tools", "vor.run.unstarted", "vor.segments.orphaned", "vor.sender.forked", "vor.sender.pending", "vor.sender.refused", "vor.sender.silent",
	"vor.senders.differ", "vor.state.differ", "vor.timestamp.cert_ends", "vor.timestamp.failed"}

// What an entry says of an alert.
const (
	AlertRaised  = "raised"
	AlertCleared = "cleared"
)

// Kinds gives every kind of entry that this version writes.
func Kinds() []string { return slices.Sorted(maps.Keys(kinds)) }

// reserved are the kinds that have a meaning in the form and that this version does not write yet.
var reserved = []string{"copy", "witness", "tree", "renewal", "repaired"}

// numbers has the number of the form of each kind, as forms.txt lists it.
var numbers = map[string]int{kindEpoch: 1, kindIdle: 1, KindPerson: 1, KindSender: 1, KindSegment: 1, KindSetting: 1, KindClock: 1, KindFork: 1,
	KindTimestamp: 1, KindExport: 1, KindTombstone: 1, KindHold: 1, KindRelease: 1, KindRetention: 1, KindWithdrawn: 1, KindAccess: 1, KindReview: 1,
	KindWriter: 1, KindAlert: 1, KindChecked: 1, KindErasure: 1}

// written are the kinds that this version writes.
var written = []string{kindEpoch, kindIdle, KindPerson, KindSender, KindSegment, KindSetting, KindClock, KindFork, KindTimestamp, KindExport, KindTombstone, KindHold, KindRelease,
	KindRetention, KindWithdrawn, KindAccess, KindReview, KindWriter, KindAlert, KindChecked, KindErasure}

// Forms gives every kind of entry that this version knows, as the name of its line in forms.txt, with its number. A kind
// without a number has 0, which no line can say.
func Forms() map[string]int {
	out := map[string]int{}
	for kind := range kinds {
		out["entry."+kind] = numbers[kind]
	}
	return out
}

// Writes gives the names of the kinds that this version writes, as writes.txt lists them.
func Writes() []string {
	out := make([]string, 0, len(written))
	for _, kind := range written {
		out = append(out, "entry."+kind)
	}
	return out
}
