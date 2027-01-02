package query

import (
	"encoding/base64"
	"encoding/hex"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/ledger"
	"github.com/iRavenIO/vor/internal/verify"
)

// states are the states of a sender.
var states = []string{domain.SenderPending, domain.SenderActive, domain.SenderForked, domain.SenderRetired}

// content is the permission to read what a record says, beside the one to see that it is there.
var content = authz.Rule{Permission: "vor.content.read"}

// Register adds the read routes. service gives the service once its stores are known, and nil before.
func Register(rt *authz.Router, service func() *Service) {
	with := func(h func(s *Service, w http.ResponseWriter, r *http.Request) error) httpx.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) error {
			s := service()
			if s == nil {
				return errs.New("store_unavailable")
			}
			if err := s.session(r.Context(), credential.From(r.Context())); err != nil {
				return err
			}
			return h(s, w, r)
		}
	}
	senders, records, chain := authz.Rule{Permission: "vor.senders.read"}, authz.Rule{Permission: "vor.records.read"}, authz.Rule{Permission: "vor.ledger.read"}
	rt.Handle("GET /vor/v1/senders", with(listSenders), senders)
	rt.Handle("GET /vor/v1/senders/{id}", with(oneSender), senders)
	rt.Handle("GET /vor/v1/streams", with(listStreams), records)
	rt.Handle("GET /vor/v1/senders/{id}/streams/{stream}", with(oneStream), records)
	rt.Handle("GET /vor/v1/senders/{id}/streams/{stream}/records", with(listRecords), records)
	rt.Handle("POST /vor/v1/senders/{id}/streams/{stream}/verify", with(verifyStream), records)
	rt.Handle("POST /vor/v1/exports", with(askExport), exports)
	rt.Handle("GET /vor/v1/exports/{id}", with(oneExport), exports)
	rt.Handle("POST /vor/v1/evidence", with(askEvidence), evidences)
	rt.Handle("GET /vor/v1/evidence/{id}", with(oneEvidence), evidences)
	rt.Handle("GET /vor/v1/notes/{id}", with(oneNote), content)
	rt.Handle("GET /vor/v1/persons/{ref}/erasure", with(oneErasure), chain)
	rt.Handle("GET /vor/v1/retention", with(listClasses), chain)
	rt.Handle("GET /vor/v1/access", with(listAccesses), chain)
	rt.Handle("GET /vor/v1/reviews", with(listReviews), chain)
	rt.Handle("GET /vor/v1/holds", with(listHolds), chain)
	rt.Handle("GET /vor/v1/ledger/head", with(ledgerHead), chain)
	rt.Handle("GET /vor/v1/ledger/blocks", with(listBlocks), chain)
}

// exports is the permission to take something out of Vör. A run is content, so its export asks for both.
var exports = authz.Rule{Permission: "vor.export"}

// exportOf is an export as the routes show it.
func exportOf(s *Service, e domain.Export, files []ExportFile) map[string]any {
	out := map[string]any{"id": e.ID, "state": e.State, "asked_at": stamp(e.Asked * 1000), "remove_at": stamp(s.Exports.RemoveAt(e) * 1000)}
	switch {
	case e.Evidence != nil:
		out["from"], out["to"], out["identities"] = stamp(e.Evidence.From), stamp(e.Evidence.To), e.Evidence.Identities
		out["samples"] = append([]domain.Sample{}, e.Evidence.Samples...)
	case e.Device == "":
		out["ledger"] = true
	default:
		out["sender"], out["device_id"], out["stream"] = e.Sender, e.Device, e.Stream
	}
	if e.State != domain.ExportReady {
		return out
	}
	out["by"], out["block"] = e.By, e.Block
	list := make([]map[string]any, len(files))
	for i, file := range files {
		list[i] = map[string]any{"name": file.Name, "sha384": file.Hash, "bytes": file.Bytes, "url": file.URL}
	}
	out["files"] = list
	return out
}

func askExport(s *Service, w http.ResponseWriter, r *http.Request) error {
	if _, err := asked(r); err != nil {
		return err
	}
	if s.Exports == nil {
		return errs.New("store_unavailable", map[string]any{"store": "objects"})
	}
	by := credential.From(r.Context())
	if err := content.Decide(by); err != nil {
		return err
	}
	var in struct {
		Sender string `json:"sender"`
		Stream string `json:"stream"`
		Ledger *bool  `json:"ledger"`
	}
	if err := httpx.Decode(r, &in, 0); err != nil {
		return err
	}
	whole := in.Ledger != nil && *in.Ledger
	switch {
	case in.Ledger != nil && (!whole || in.Sender != "" || in.Stream != ""):
		return httpx.Invalid("ledger")
	case !whole && in.Sender == "":
		return httpx.Invalid("sender")
	case !whole && in.Stream == "":
		return httpx.Invalid("stream")
	}
	e, err := s.Exports.Ask(r.Context(), by, in.Sender, in.Stream, whole)
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusAccepted, exportOf(s, e, nil))
}

func oneExport(s *Service, w http.ResponseWriter, r *http.Request) error {
	if _, err := asked(r); err != nil {
		return err
	}
	if s.Exports == nil {
		return errs.New("store_unavailable", map[string]any{"store": "objects"})
	}
	e, files, err := s.Exports.One(r.Context(), r.PathValue("id"))
	if e.Evidence != nil {
		// It has a route and a permission of its own.
		return errs.New("export_not_found")
	}
	if err != nil {
		return err
	}
	w.Header().Set("Cache-Control", "no-store")
	return httpx.JSON(w, http.StatusOK, exportOf(s, e, files))
}

// asked reads the query of a request. A name that the route does not know is refused, and so is one that comes twice.
func asked(r *http.Request, names ...string) (map[string]string, error) {
	out := map[string]string{}
	for name, values := range r.URL.Query() {
		if !slices.Contains(names, name) || len(values) != 1 {
			return nil, httpx.Invalid(name)
		}
		out[name] = values[0]
	}
	return out, nil
}

// number reads a whole number from 1 on, or gives what stands for none.
func number(q map[string]string, name string, none int64) (int64, error) {
	text, ok := q[name]
	if !ok {
		return none, nil
	}
	n, err := strconv.ParseInt(text, 10, 64)
	if err != nil || n < 1 {
		return 0, httpx.Invalid(name)
	}
	return n, nil
}

func truth(q map[string]string, name string) (bool, error) {
	switch q[name] {
	case "", "false":
		return false, nil
	case "true":
		return true, nil
	}
	return false, httpx.Invalid(name)
}

// moment reads a time as RFC 3339 and gives it in microseconds, or 0 for none.
func moment(q map[string]string, name string) (int64, error) {
	text, ok := q[name]
	if !ok {
		return 0, nil
	}
	at, err := time.Parse(time.RFC3339Nano, text)
	if err != nil || at.UnixMicro() < 1 {
		return 0, httpx.Invalid(name)
	}
	return at.UnixMicro(), nil
}

func senderOf(is domain.Listed) map[string]any {
	out := map[string]any{"id": is.ID, "device_id": is.DeviceID, "sort": is.Sort, "state": is.State, "owner": is.Owner,
		"label": is.Label, "key_ids": is.KeyIDs(), "enrolled_block": is.Block}
	if is.Class != "" {
		out["class"] = is.Class
	}
	if is.Next != "" {
		out["next_class"], out["next_class_from"] = is.Next, stamp(is.NextFrom)
	}
	if is.Previous != "" {
		out["previous"] = is.Previous
	}
	return out
}

func listSenders(s *Service, w http.ResponseWriter, r *http.Request) error {
	q, err := asked(r, "state", "owner", "cursor", "limit")
	if err != nil {
		return err
	}
	page, err := httpx.ReadPage(r)
	if err != nil {
		return err
	}
	if state, ok := q["state"]; ok && !slices.Contains(states, state) {
		return httpx.Invalid("state")
	}
	if owner, ok := q["owner"]; ok && !ids.Valid(owner, "vp") {
		return httpx.Invalid("owner")
	}
	var after struct {
		ID string `json:"id"`
	}
	if page.Cursor != "" {
		if err := httpx.DecodeCursor(page.Cursor, &after); err != nil {
			return err
		}
	}
	// One more than asked tells whether there is a next page.
	rows, err := s.List(r.Context(), q["state"], q["owner"], after.ID, page.Limit+1)
	if err != nil {
		return err
	}
	out := map[string]any{}
	if len(rows) > page.Limit {
		rows = rows[:page.Limit]
		after.ID = rows[len(rows)-1].ID
		out["next_cursor"] = httpx.EncodeCursor(after)
	}
	list := make([]map[string]any, len(rows))
	for i, is := range rows {
		list[i] = senderOf(is)
	}
	out["senders"] = list
	return httpx.JSON(w, http.StatusOK, out)
}

func oneSender(s *Service, w http.ResponseWriter, r *http.Request) error {
	if _, err := asked(r); err != nil {
		return err
	}
	id := r.PathValue("id")
	if !ids.Valid(id, "snd") {
		return errs.New("sender_not_found")
	}
	is, counts, err := s.Sender(r.Context(), id)
	if err != nil {
		return err
	}
	out := senderOf(is)
	all := is.AllKeys()
	keys := make([]map[string]any, len(all))
	for i, k := range all {
		keys[i] = map[string]any{"alg": k.Alg, "key_id": k.ID, "public_key": base64.StdEncoding.EncodeToString(k.Public), "from_block": k.From}
		if k.Until > 0 {
			keys[i]["until_block"] = k.Until
		}
	}
	out["keys"] = keys
	// Without the index the sender is still shown, without what it has sent.
	if counts != nil {
		out["streams"], out["records"] = counts.Streams, counts.Records
		if counts.Last > 0 {
			out["last_receipt_at"] = stamp(counts.Last)
		}
	}
	return httpx.JSON(w, http.StatusOK, out)
}

func streamOf(sender string, is domain.Stream) map[string]any {
	out := map[string]any{"sender": sender, "device_id": is.Device, "stream": is.ID, "seq": is.Seq, "records": is.Records, "state": is.State}
	if is.First > 0 {
		out["first_ts"] = stamp(is.First)
	}
	if is.Last > 0 {
		out["last_ts"] = stamp(is.Last)
	}
	return out
}

func listStreams(s *Service, w http.ResponseWriter, r *http.Request) error {
	q, err := asked(r, "sender", "from", "to", "state", "cursor", "limit")
	if err != nil {
		return err
	}
	page, err := httpx.ReadPage(r)
	if err != nil {
		return err
	}
	if sender, ok := q["sender"]; ok && !ids.Valid(sender, "snd") {
		return httpx.Invalid("sender")
	}
	if state, ok := q["state"]; ok && !word.MatchString(state) {
		return httpx.Invalid("state")
	}
	from, err := moment(q, "from")
	if err != nil {
		return err
	}
	to, err := moment(q, "to")
	if err != nil {
		return err
	}
	if to > 0 && to < from {
		return httpx.Invalid("to")
	}
	var after struct {
		Device string `json:"device"`
		Stream string `json:"stream"`
	}
	if page.Cursor != "" {
		if err := httpx.DecodeCursor(page.Cursor, &after); err != nil {
			return err
		}
	}
	rows, err := s.Streams(r.Context(), q["sender"], q["state"], from, to, after.Device, after.Stream, page.Limit+1)
	if err != nil {
		return err
	}
	out := map[string]any{}
	if len(rows) > page.Limit {
		rows = rows[:page.Limit]
		after.Device, after.Stream = rows[len(rows)-1].Device, rows[len(rows)-1].ID
		out["next_cursor"] = httpx.EncodeCursor(after)
	}
	list := make([]map[string]any, len(rows))
	for i, is := range rows {
		list[i] = streamOf(is.Sender, is.Stream)
	}
	out["streams"] = list
	return httpx.JSON(w, http.StatusOK, out)
}

// route gives the sender and the stream that a route names. A name that can be neither is not found.
func route(r *http.Request) (id, stream string, err error) {
	id, stream = r.PathValue("id"), r.PathValue("stream")
	if !ids.Valid(id, "snd") {
		return "", "", errs.New("sender_not_found")
	}
	return id, stream, nil
}

func oneStream(s *Service, w http.ResponseWriter, r *http.Request) error {
	if _, err := asked(r); err != nil {
		return err
	}
	id, stream, err := route(r)
	if err != nil {
		return err
	}
	is, err := s.Stream(r.Context(), id, stream)
	if err != nil {
		return err
	}
	out := streamOf(id, is.Stream)
	delete(out, "seq")
	out["head"] = map[string]any{"seq": is.Seq, "hash": is.Head, "block": is.Block}
	if is.Ended > 0 {
		out["ended_through"], out["ended_cause"], out["readable_from"] = is.Ended, is.EndedCause, is.Ended+1
	}
	seals := map[string]any{"held": is.Seals, "newest_seq": is.SealSeq}
	if is.SealTs > 0 {
		seals["newest_ts"] = stamp(is.SealTs)
	}
	out["seals"] = seals
	return httpx.JSON(w, http.StatusOK, out)
}

// verifyStream checks a stored run in place. The answer is a verdict, also when it names a fault: the check itself
// succeeded.
func verifyStream(s *Service, w http.ResponseWriter, r *http.Request) error {
	if _, err := asked(r); err != nil {
		return err
	}
	id, stream, err := route(r)
	if err != nil {
		return err
	}
	is, err := s.Verify(r.Context(), id, stream)
	if err != nil {
		return err
	}
	if err := traced(s, r, id, domain.AccessNote{What: domain.AccessVerify, Stream: stream}); err != nil {
		return err
	}
	out := map[string]any{"verdict": is.State, "records": is.Records, "sealed_through": is.SealedThrough}
	if is.State == verify.Fault {
		fault := map[string]any{"kind": is.Kind}
		if is.Seq > 0 {
			fault["seq"] = is.Seq
		}
		if is.Block > 0 {
			fault["block"] = is.Block
		}
		out["fault"], out["faults"] = fault, is.Count
	}
	return httpx.JSON(w, http.StatusOK, out)
}

// traced has the ledger say that the caller reads something of a sender.
func traced(s *Service, r *http.Request, sender string, note domain.AccessNote) error {
	is, found, err := s.Senders.One(r.Context(), sender)
	if err != nil {
		return away(r.Context(), "database", err)
	}
	if !found {
		return errs.New("sender_not_found")
	}
	note.Device = is.DeviceID
	return s.trace(r.Context(), credential.From(r.Context()), note)
}

func listRecords(s *Service, w http.ResponseWriter, r *http.Request) error {
	q, err := asked(r, "from_seq", "kind", "limit", "content")
	if err != nil {
		return err
	}
	id, stream, err := route(r)
	if err != nil {
		return err
	}
	page, err := httpx.ReadPage(r)
	if err != nil {
		return err
	}
	from, err := number(q, "from_seq", 1)
	if err != nil {
		return err
	}
	if kind, ok := q["kind"]; ok && !word.MatchString(kind) {
		return httpx.Invalid("kind")
	}
	whole, err := truth(q, "content")
	if err != nil {
		return err
	}
	if whole {
		// What a record says is its own permission. It is asked before anything is read.
		if err := content.Decide(credential.From(r.Context())); err != nil {
			return err
		}
	}
	rows, next, err := s.Records(r.Context(), id, stream, from, q["kind"], page.Limit, whole)
	if err != nil {
		return err
	}
	// A page without a record hands out no content.
	if whole && len(rows) > 0 {
		if err := traced(s, r, id, domain.AccessNote{What: domain.AccessContent, Stream: stream, From: from, To: rows[len(rows)-1].Seq}); err != nil {
			return err
		}
		w.Header().Set("Cache-Control", "no-store")
	}
	out := map[string]any{}
	if next > 0 {
		out["next_from_seq"] = next
	}
	list := make([]map[string]any, len(rows))
	for i, is := range rows {
		one := map[string]any{"seq": is.Seq, "hash16": hex.EncodeToString(is.Hash16[:]), "kind": is.Kind, "origin": is.Origin,
			"outcome": is.Outcome, "received_at": stamp(is.Received), "block": is.Block}
		if is.Ts > 0 {
			one["ts"] = stamp(is.Ts)
		}
		if whole {
			one["hash"], one["bytes"] = record.HashOf(is.Bytes).String(), base64.StdEncoding.EncodeToString(is.Bytes)
		}
		list[i] = one
	}
	out["records"] = list
	return httpx.JSON(w, http.StatusOK, out)
}

func blockOf(b *ledger.Block, entries bool) map[string]any {
	out := map[string]any{"n": b.N, "hash": b.Hash.String(), "at": stamp(b.At), "header": base64.StdEncoding.EncodeToString(b.Signed)}
	hashes := make([]string, len(b.Entries))
	lines := make([]string, len(b.Entries))
	for i, e := range b.Entries {
		hashes[i], lines[i] = e.Hash.String(), string(e.Line)
	}
	out["entry_hashes"] = hashes
	if entries {
		out["entries"] = lines
	}
	return out
}

func ledgerHead(s *Service, w http.ResponseWriter, r *http.Request) error {
	if _, err := asked(r); err != nil {
		return err
	}
	b, err := s.Head(r.Context())
	if err != nil {
		return err
	}
	if b == nil {
		return errs.New("not_found")
	}
	return httpx.JSON(w, http.StatusOK, blockOf(b, false))
}

func listBlocks(s *Service, w http.ResponseWriter, r *http.Request) error {
	q, err := asked(r, "from", "limit", "entries")
	if err != nil {
		return err
	}
	page, err := httpx.ReadPage(r)
	if err != nil {
		return err
	}
	from, err := number(q, "from", 1)
	if err != nil {
		return err
	}
	entries, err := truth(q, "entries")
	if err != nil {
		return err
	}
	blocks, err := s.Blocks(r.Context(), from, page.Limit+1)
	if err != nil {
		return err
	}
	out := map[string]any{}
	if len(blocks) > page.Limit {
		out["next_from"] = blocks[page.Limit].N
		blocks = blocks[:page.Limit]
	}
	list := make([]map[string]any, len(blocks))
	for i, b := range blocks {
		list[i] = blockOf(b, entries)
	}
	out["blocks"] = list
	return httpx.JSON(w, http.StatusOK, out)
}
