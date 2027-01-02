package ingest

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/vor/internal/domain"
	"github.com/iRavenIO/vor/internal/note"
)

const (
	maxLabel   = 100
	maxStreams = 100
)

// Register adds the routes. service gives nil until the ledger is followed.
func Register(rt *authz.Router, service func() *Service) {
	with := func(h func(s *Service, w http.ResponseWriter, r *http.Request) error) httpx.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) error {
			s := service()
			if s == nil {
				return errs.New("store_unavailable")
			}
			return fault(r.Context(), h(s, w, r))
		}
	}
	// Every signed-in user may send, except an auditor: they write nothing but a review.
	sending := func(h func(s *Service, w http.ResponseWriter, r *http.Request) error) httpx.HandlerFunc {
		next := with(h)
		return func(w http.ResponseWriter, r *http.Request) error {
			if credential.From(r.Context()).Role == domain.RoleAuditor {
				return errs.New("forbidden")
			}
			return next(w, r)
		}
	}
	send := authz.Rule{Permission: "vor.send", AllowUser: true, UserScope: "vor.send"}
	act := authz.Rule{Permission: "vor.senders.write"}
	rt.Handle("POST /vor/v1/ingest/challenges", sending(challenge), send)
	rt.Handle("POST /vor/v1/ingest/senders", sending(enrol), send)
	rt.Handle("GET /vor/v1/ingest/senders/{device_id}", sending(own), send)
	rt.Handle("POST /vor/v1/ingest/senders/{device_id}/keys", sending(changeKeys), send)
	rt.Handle("POST /vor/v1/ingest/senders/{device_id}/heads", sending(showHeads), send)
	rt.Handle("POST /vor/v1/ingest/batches", sending(takeBatch), send)
	rt.Handle("POST /vor/v1/acts/senders/{id}/approve", with(approve), act, httpx.Idempotent())
	rt.Handle("POST /vor/v1/acts/senders/{id}/retire", with(retire), act, httpx.Idempotent())
	rt.Handle("POST /vor/v1/acts/notes/{id}/remove", with(removeNote), authz.Rule{Permission: "vor.records.delete"}, httpx.Idempotent())
	rt.Handle("POST /vor/v1/acts/senders/{id}/streams/{stream}/delete", with(deleteStream), authz.Rule{Permission: "vor.records.delete"},
		httpx.Idempotent())
	rt.Handle("POST /vor/v1/acts/deletions/{id}/confirm", with(confirmDeletion), authz.Rule{Permission: "vor.records.confirm"}, httpx.Idempotent())
	classes := authz.Rule{Permission: "vor.retention.write"}
	rt.Handle("POST /vor/v1/acts/persons/{ref}/erase", with(erasePerson), authz.Rule{Permission: "vor.records.delete"}, httpx.Idempotent())
	rt.Handle("PUT /vor/v1/acts/retention/{class}", with(putClass), classes, httpx.Idempotent())
	rt.Handle("POST /vor/v1/acts/retention/{class}/withdraw", with(withdrawClass), classes, httpx.Idempotent())
	rt.Handle("POST /vor/v1/acts/senders/{id}/class", with(moveSender), classes, httpx.Idempotent())
	rt.Handle("POST /vor/v1/acts/changes/{id}/confirm", with(confirmChange), authz.Rule{Permission: "vor.records.confirm"}, httpx.Idempotent())
	holds := authz.Rule{Permission: "vor.holds.write"}
	rt.Handle("POST /vor/v1/acts/holds", with(createHold), holds, httpx.Idempotent())
	rt.Handle("POST /vor/v1/acts/holds/{id}/release", with(releaseHold), holds, httpx.Idempotent())
	rt.Handle("POST /vor/v1/acts/alerts/{key}/note", with(noteAlert), authz.Rule{Permission: "vor.alerts.write"}, httpx.Idempotent())
	rt.Handle("POST /vor/v1/acts/reviews", with(createReview), authz.Rule{Permission: "vor.reviews.write"}, httpx.Idempotent())
	rt.Handle("POST /vor/v1/acts/ledger/restore", with(acceptRestore), authz.Rule{Permission: "vor.ledger.restore"}, httpx.Idempotent())
	rt.Handle("POST /vor/v1/acts/ledger/keys", with(renewKeys), authz.Rule{Permission: "vor.ledger.keys"}, httpx.Idempotent())
}

func renewKeys(s *Service, w http.ResponseWriter, r *http.Request) error {
	var in struct {
		Reason string `json:"reason"`
	}
	if err := httpx.Decode(r, &in, 0); err != nil {
		return err
	}
	is, err := s.RenewKeys(r.Context(), by(r), in.Reason)
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"epoch": is.Epoch, "block": is.N, "hash": is.Hash.String(),
		"header": base64.StdEncoding.EncodeToString(is.Signed)})
}

func acceptRestore(s *Service, w http.ResponseWriter, r *http.Request) error {
	if r.ContentLength != 0 {
		if err := httpx.Decode(r, &struct{}{}, 0); err != nil {
			return err
		}
	}
	is, err := s.Restore(r.Context(), by(r))
	if err != nil {
		return err
	}
	behind, skipped := []map[string]any{}, []map[string]any{}
	for _, m := range is.Behind {
		behind = append(behind, map[string]any{"epoch": m.Epoch, "n": m.N, "hash": m.Hash})
	}
	for _, o := range is.Skipped() {
		skipped = append(skipped, map[string]any{"n": o.N, "digest": o.Digest})
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"epoch": is.Epoch, "block": is.N, "hash": is.Hash.String(),
		"header": base64.StdEncoding.EncodeToString(is.Signed), "behind": behind, "skipped": skipped})
}

func answer(w http.ResponseWriter, status int, is domain.Sender) error {
	out := map[string]any{"id": is.ID, "device_id": is.DeviceID, "sort": is.Sort, "state": is.State, "key_ids": is.KeyIDs()}
	if is.Class != "" {
		out["class"] = is.Class
	}
	if is.Next != "" {
		out["next_class"], out["next_class_from"] = is.Next, stampOf(is.NextFrom)
	}
	if is.Previous != "" {
		out["previous"] = is.Previous
	}
	return httpx.JSON(w, status, out)
}

func by(r *http.Request) caller { return callerOf(credential.From(r.Context())) }

func challenge(s *Service, w http.ResponseWriter, r *http.Request) error {
	nonce, ends, err := s.Challenge(r.Context(), by(r))
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"nonce": nonce, "expires_at": ends.UTC().Format("2006-01-02T15:04:05.000Z")})
}

func enrol(s *Service, w http.ResponseWriter, r *http.Request) error {
	var in struct {
		Label     string `json:"label"`
		Sort      string `json:"sort"`
		Statement string `json:"statement"`
	}
	if err := httpx.Decode(r, &in, 2*domain.MaxStatement); err != nil {
		return err
	}
	if strings.TrimSpace(in.Label) == "" || utf8.RuneCountInString(in.Label) > maxLabel || strings.ContainsFunc(in.Label, unicode.IsControl) {
		return httpx.Invalid("label")
	}
	if in.Sort == "" {
		in.Sort = domain.SenderSorts[0]
	}
	if !slices.Contains(domain.SenderSorts, in.Sort) {
		return httpx.Invalid("sort")
	}
	signed, err := base64.StdEncoding.DecodeString(in.Statement)
	if err != nil {
		return httpx.Invalid("statement")
	}
	is, err := s.Enrol(r.Context(), by(r), in.Label, in.Sort, signed)
	if err != nil {
		return err
	}
	return answer(w, http.StatusCreated, is)
}

func changeKeys(s *Service, w http.ResponseWriter, r *http.Request) error {
	var in struct {
		Statement string `json:"statement"`
	}
	if err := httpx.Decode(r, &in, 2*domain.MaxStatement); err != nil {
		return err
	}
	signed, err := base64.StdEncoding.DecodeString(in.Statement)
	if err != nil {
		return httpx.Invalid("statement")
	}
	is, err := s.ChangeKeys(r.Context(), by(r), r.PathValue("device_id"), signed)
	if err != nil {
		return err
	}
	return answer(w, http.StatusOK, is)
}

func own(s *Service, w http.ResponseWriter, r *http.Request) error {
	is, err := s.Own(r.Context(), by(r), r.PathValue("device_id"))
	if err != nil {
		return err
	}
	return answer(w, http.StatusOK, is)
}

// takeBatch is POST /vor/v1/ingest/batches. A record counts as held only when the receipt of the answer names it.
func takeBatch(s *Service, w http.ResponseWriter, r *http.Request) error {
	if kind, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); kind != "application/x-ndjson" {
		return httpx.Invalid("content_type")
	}
	most := s.MaxBatch()
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, most+1))
	if tooLarge := (*http.MaxBytesError)(nil); errors.As(err, &tooLarge) {
		return errs.New("batch_too_large")
	}
	if err != nil {
		return httpx.Invalid("body")
	}
	b, err := ReadBatch(body, most)
	if err != nil {
		return err
	}
	took, err := s.Take(r.Context(), by(r), b)
	if err != nil {
		return err
	}
	held := map[string]any{"seq": took.Seq}
	if took.Seq > 0 {
		held["hash"], held["block"] = took.Hash.String(), took.Block
	}
	out := map[string]any{"stream": took.Stream, "accepted": took.Accepted, "repeated": took.Repeated, "waiting": took.Waiting, "held": held}
	// A record counts as held only when a receipt names it. Records that wait have none.
	if took.Receipt != nil {
		out["receipt"] = took.Receipt
	}
	return httpx.JSON(w, http.StatusOK, out)
}

func showHeads(s *Service, w http.ResponseWriter, r *http.Request) error {
	var in struct {
		Streams []string        `json:"streams"`
		Known   json.RawMessage `json:"known"`
	}
	if err := httpx.Decode(r, &in, 0); err != nil {
		return err
	}
	if len(in.Streams) == 0 || len(in.Streams) > maxStreams ||
		slices.ContainsFunc(in.Streams, func(id string) bool { return id != record.StreamInstall && !record.IsRunID(id) }) {
		return httpx.Invalid("streams")
	}
	found, n, hash, err := s.Heads(r.Context(), by(r), r.PathValue("device_id"), in.Streams, knownOf(in.Known))
	if err != nil {
		return err
	}
	var out []map[string]any
	for _, h := range found {
		one := map[string]any{"stream": h.Stream, "seq": h.Seq, "waiting": h.Waiting}
		if h.Seq > 0 {
			one["hash"], one["block"] = h.Hash.String(), h.Block
		}
		if h.Forked {
			one["forked"] = true
		}
		if h.Deleted {
			one["deleted"] = true
		}
		out = append(out, one)
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"streams": out, "ledger": map[string]any{"n": n, "hash": hash.String()}})
}

func approve(s *Service, w http.ResponseWriter, r *http.Request) error {
	var in struct {
		Class    string `json:"class"`
		Previous string `json:"previous"`
	}
	if r.ContentLength != 0 {
		if err := httpx.Decode(r, &in, 0); err != nil {
			return err
		}
	}
	if in.Class != "" && !classForm.MatchString(in.Class) {
		return httpx.Invalid("class")
	}
	if in.Previous != "" && !ids.Valid(in.Previous, "snd") {
		return httpx.Invalid("previous")
	}
	is, err := s.Approve(r.Context(), by(r), r.PathValue("id"), in.Class, in.Previous)
	if err != nil {
		return err
	}
	return answer(w, http.StatusOK, is)
}

func retire(s *Service, w http.ResponseWriter, r *http.Request) error {
	var in struct {
		Reason string `json:"reason"`
	}
	if err := httpx.Decode(r, &in, 0); err != nil {
		return err
	}
	if note.Check(in.Reason) != nil {
		return httpx.Invalid("reason")
	}
	is, err := s.Retire(r.Context(), by(r), r.PathValue("id"), in.Reason)
	if err != nil {
		return err
	}
	return answer(w, http.StatusOK, is)
}

func deleteStream(s *Service, w http.ResponseWriter, r *http.Request) error {
	var in struct {
		Reason string `json:"reason"`
	}
	if err := httpx.Decode(r, &in, 0); err != nil {
		return err
	}
	if note.Check(in.Reason) != nil {
		return httpx.Invalid("reason")
	}
	if s.Asking.Two() {
		asked, done, err := s.Ask(r.Context(), by(r), r.PathValue("id"), r.PathValue("stream"), in.Reason)
		if err != nil {
			return err
		}
		if asked.ID == "" {
			return answerDeleted(w, done)
		}
		return httpx.JSON(w, http.StatusAccepted, map[string]any{"id": asked.ID, "sender": asked.Sender, "device_id": asked.Device,
			"stream": asked.Stream, "state": domain.DeletionAsked, "asked_at": asked.At.UTC().Format(time.RFC3339Nano),
			"ends_at": asked.Ends.UTC().Format(time.RFC3339Nano)})
	}
	is, err := s.Delete(r.Context(), by(r), r.PathValue("id"), r.PathValue("stream"), in.Reason)
	if err != nil {
		return err
	}
	return answerDeleted(w, is)
}

func erasePerson(s *Service, w http.ResponseWriter, r *http.Request) error {
	var in struct {
		Reason string `json:"reason"`
		Policy bool   `json:"policy"`
	}
	if err := httpx.Decode(r, &in, 0); err != nil {
		return err
	}
	if note.Check(in.Reason) != nil {
		return httpx.Invalid("reason")
	}
	ref := r.PathValue("ref")
	// The end of a floor that the organisation chose itself needs two persons, also where a deletion needs one.
	if in.Policy || s.Asking.Two() {
		asked, err := s.AskErasure(r.Context(), by(r), ref, in.Reason, in.Policy)
		if err != nil {
			return err
		}
		return httpx.JSON(w, http.StatusAccepted, map[string]any{"id": asked.ID, "ref": ref, "policy": in.Policy, "state": domain.DeletionAsked,
			"asked_at": asked.At.UTC().Format(time.RFC3339Nano), "ends_at": asked.Ends.UTC().Format(time.RFC3339Nano)})
	}
	is, err := s.Erase(r.Context(), by(r), ref, in.Reason, false)
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, is.Shown())
}

func confirmDeletion(s *Service, w http.ResponseWriter, r *http.Request) error {
	if r.ContentLength != 0 {
		if err := httpx.Decode(r, &struct{}{}, 0); err != nil {
			return err
		}
	}
	gone, erasure, err := s.ConfirmErasure(r.Context(), by(r), r.PathValue("id"))
	if err != nil {
		return err
	}
	if erasure {
		return httpx.JSON(w, http.StatusOK, gone.Shown())
	}
	is, err := s.Confirm(r.Context(), by(r), r.PathValue("id"))
	if err != nil {
		return err
	}
	return answerDeleted(w, is)
}

func stampOf(micros int64) string { return time.UnixMicro(micros).UTC().Format(time.RFC3339Nano) }

func putClass(s *Service, w http.ResponseWriter, r *http.Request) error {
	var in struct {
		MinDays *int64 `json:"min_days"`
		MaxDays *int64 `json:"max_days"`
		Ground  string `json:"ground"`
	}
	if err := httpx.Decode(r, &in, 0); err != nil {
		return err
	}
	if in.MinDays == nil {
		return httpx.Invalid("min_days")
	}
	c := ClassAsked{Class: r.PathValue("class"), MinDays: *in.MinDays, Ground: in.Ground}
	if in.MaxDays != nil {
		if c.MaxDays = *in.MaxDays; c.MaxDays < 1 {
			return httpx.Invalid("max_days")
		}
	}
	is, asked, err := s.PutClass(r.Context(), by(r), c)
	if err != nil {
		return err
	}
	if asked.ID != "" {
		return answerAsked(w, asked)
	}
	return answerClass(w, s, is)
}

func answerAsked(w http.ResponseWriter, is domain.Asked) error {
	return httpx.JSON(w, http.StatusAccepted, map[string]any{"id": is.ID, "state": domain.DeletionAsked,
		"asked_at": is.At.UTC().Format(time.RFC3339Nano), "ends_at": is.Ends.UTC().Format(time.RFC3339Nano)})
}

func answerClass(w http.ResponseWriter, s *Service, is domain.ClassChange) error {
	out := map[string]any{"class": is.Class, "min_days": is.MinDays, "ground": is.Ground, "from": stampOf(is.Counts()), "state": "counts"}
	if is.MaxDays != 0 {
		out["max_days"] = is.MaxDays
	}
	if is.Counts() > s.Clock.Now().UnixMicro() {
		out["state"] = "pending"
	}
	return httpx.JSON(w, http.StatusOK, out)
}

func withdrawClass(s *Service, w http.ResponseWriter, r *http.Request) error {
	if r.ContentLength != 0 {
		if err := httpx.Decode(r, &struct{}{}, 0); err != nil {
			return err
		}
	}
	if err := s.WithdrawClass(r.Context(), by(r), r.PathValue("class")); err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"class": r.PathValue("class"), "state": "withdrawn"})
}

func moveSender(s *Service, w http.ResponseWriter, r *http.Request) error {
	var in struct {
		Class string `json:"class"`
	}
	if err := httpx.Decode(r, &in, 0); err != nil {
		return err
	}
	is, asked, err := s.Move(r.Context(), by(r), r.PathValue("id"), in.Class)
	if err != nil {
		return err
	}
	if asked.ID != "" {
		return answerAsked(w, asked)
	}
	return answer(w, http.StatusOK, is)
}

func confirmChange(s *Service, w http.ResponseWriter, r *http.Request) error {
	if r.ContentLength != 0 {
		if err := httpx.Decode(r, &struct{}{}, 0); err != nil {
			return err
		}
	}
	is, moved, err := s.ConfirmChange(r.Context(), by(r), r.PathValue("id"))
	if err != nil {
		return err
	}
	if moved.ID != "" {
		return answer(w, http.StatusOK, moved)
	}
	return answerClass(w, s, is)
}

func createHold(s *Service, w http.ResponseWriter, r *http.Request) error {
	var in HoldAsked
	if err := httpx.Decode(r, &in, 0); err != nil {
		return err
	}
	is, err := s.Hold(r.Context(), by(r), in)
	if err != nil {
		return err
	}
	out := map[string]any{"id": is.ID, "scope": is.Scope, "state": domain.HoldStands, "block": is.Block}
	for name, value := range map[string]string{"sender": in.Sender, "device_id": is.Device, "stream": is.Stream, "ref": is.Ref} {
		if value != "" {
			out[name] = value
		}
	}
	return httpx.JSON(w, http.StatusOK, out)
}

func noteAlert(s *Service, w http.ResponseWriter, r *http.Request) error {
	var in struct {
		Text string `json:"text"`
	}
	if err := httpx.Decode(r, &in, 0); err != nil {
		return err
	}
	block, err := s.NoteAlert(r.Context(), by(r), r.PathValue("key"), in.Text)
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"key": r.PathValue("key"), "block": block})
}

func createReview(s *Service, w http.ResponseWriter, r *http.Request) error {
	var in ReviewAsked
	if err := httpx.Decode(r, &in, 0); err != nil {
		return err
	}
	is, err := s.Review(r.Context(), by(r), in)
	if err != nil {
		return err
	}
	out := map[string]any{"scope": is.Scope, "result": in.Result, "block": is.Block}
	for name, value := range map[string]string{"sender": is.Sender, "device_id": is.Device, "stream": is.Stream} {
		if value != "" {
			out[name] = value
		}
	}
	return httpx.JSON(w, http.StatusOK, out)
}

func releaseHold(s *Service, w http.ResponseWriter, r *http.Request) error {
	var in struct {
		Reason string `json:"reason"`
	}
	if err := httpx.Decode(r, &in, 0); err != nil {
		return err
	}
	if note.Check(in.Reason) != nil {
		return httpx.Invalid("reason")
	}
	is, err := s.Release(r.Context(), by(r), r.PathValue("id"), in.Reason)
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"id": is.Hold, "state": domain.HoldReleased, "released_block": is.Block})
}

func answerDeleted(w http.ResponseWriter, is Deleted) error {
	out := map[string]any{"id": is.ID, "sender": is.Sender, "device_id": is.Device, "stream": is.Stream, "first": is.First, "last": is.Last,
		"cause": is.Cause, "block": is.Block, "at": is.At.UTC().Format(time.RFC3339Nano), "state": is.State, "remains": Remains}
	if !is.CompleteOn.IsZero() {
		out["removed_at"], out["complete_on"] = is.Removed.UTC().Format(time.RFC3339Nano), is.CompleteOn.UTC().Format(time.RFC3339Nano)
	}
	return httpx.JSON(w, http.StatusOK, out)
}

func removeNote(s *Service, w http.ResponseWriter, r *http.Request) error {
	is, err := s.RemoveNote(r.Context(), by(r), r.PathValue("id"))
	if err != nil {
		return err
	}
	out := map[string]any{"id": is.ID, "block": is.EndBlock, "at": is.Ended.Format(time.RFC3339Nano), "state": is.State}
	if !is.CompleteOn.IsZero() {
		out["removed_at"], out["complete_on"] = is.Removed.Format(time.RFC3339Nano), is.CompleteOn.Format(time.RFC3339Nano)
	}
	return httpx.JSON(w, http.StatusOK, out)
}
