package send

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/iRavenIO/aviary/go/record"
)

// Credential gives the token of a request. It is asked for each one, so a token can change.
type Credential func(ctx context.Context) (string, error)

// Token is a credential that stays the same.
func Token(token string) Credential {
	return func(context.Context) (string, error) { return token, nil }
}

// TokenFile is a credential in a file, which is read for each request.
func TokenFile(path string) Credential {
	return func(context.Context) (string, error) {
		b, err := os.ReadFile(path)
		if err != nil {
			return "", err
		}
		return strings.TrimSpace(string(b)), nil
	}
}

// Refusal is an answer of Vör that is no yes.
type Refusal struct {
	// Status is the one of HTTP, and Code the name of the error, sender_pending for example.
	Status int
	Code   string
	// Reason says more of a refused batch.
	Reason string
	// After is how long Vör asks to wait, or 0.
	After time.Duration

	have struct {
		Seq  int64  `json:"seq"`
		Hash string `json:"hash"`
	}
}

func (r *Refusal) Error() string {
	if r.Reason != "" {
		return fmt.Sprintf("send: Vör answered %d %s (%s)", r.Status, r.Code, r.Reason)
	}
	return fmt.Sprintf("send: Vör answered %d %s", r.Status, r.Code)
}

// mostAnswer is the longest answer that is read. A receipt names every entry of its block.
const mostAnswer = 16 << 20

// ask sends one request and reads the answer into out.
func (s *Sender) ask(ctx context.Context, method, path, kind string, body []byte, out any) error {
	token, err := s.credential(ctx)
	if err != nil {
		return fmt.Errorf("send: there is no credential: %w", err)
	}
	r, err := http.NewRequestWithContext(ctx, method, s.address+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	r.Header.Set("Authorization", "Bearer "+token)
	if kind != "" {
		r.Header.Set("Content-Type", kind)
	}
	answer, err := s.client.Do(r)
	if err != nil {
		return fmt.Errorf("send: Vör does not answer: %w", err)
	}
	defer func() { _ = answer.Body.Close() }()
	b, err := io.ReadAll(io.LimitReader(answer.Body, mostAnswer+1))
	if err != nil {
		return fmt.Errorf("send: the answer broke off: %w", err)
	}
	if answer.StatusCode/100 != 2 {
		return refusal(answer, b)
	}
	if len(b) > mostAnswer {
		return errors.New("send: the answer is too long")
	}
	if err := json.Unmarshal(b, out); err != nil {
		return fmt.Errorf("send: the answer is not one of Vör: %w", err)
	}
	return nil
}

func refusal(answer *http.Response, body []byte) *Refusal {
	out := &Refusal{Status: answer.StatusCode, Code: "unknown"}
	var is struct {
		Error struct {
			Code    string          `json:"code"`
			Details json.RawMessage `json:"details"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &is) == nil && is.Error.Code != "" {
		out.Code = is.Error.Code
	}
	var details struct {
		Reason string          `json:"reason"`
		Have   json.RawMessage `json:"have"`
	}
	if json.Unmarshal(is.Error.Details, &details) == nil {
		out.Reason = details.Reason
		_ = json.Unmarshal(details.Have, &out.have)
	}
	if seconds, err := strconv.Atoi(answer.Header.Get("Retry-After")); err == nil && seconds > 0 {
		out.After = time.Duration(seconds) * time.Second
	}
	return out
}

func (s *Sender) json(ctx context.Context, method, path string, in, out any) error {
	var body []byte
	kind := ""
	if in != nil {
		var err error
		if body, err = json.Marshal(in); err != nil {
			return err
		}
		kind = "application/json"
	}
	return s.ask(ctx, method, path, kind, body, out)
}

// State is what Vör knows of this sender.
type State struct {
	ID string `json:"id"`
	// State is pending, active, forked or retired.
	State string `json:"state"`
	Sort  string `json:"sort"`
}

// State asks what Vör knows of this sender. One that is not enrolled is the Refusal sender_not_found.
func (s *Sender) State(ctx context.Context) (State, error) {
	var out State
	return out, s.json(ctx, http.MethodGet, "/vor/v1/ingest/senders/"+s.device, nil, &out)
}

// Enrol makes this sender known to Vör, as a service or a collector. Somebody has to approve it there, and compares
// KeyIDs first. A sender that is known already stays as it is.
func (s *Sender) Enrol(ctx context.Context, label, sort string) (State, error) {
	if sort != "service" && sort != "collector" {
		return State{}, errors.New("send: the sort of a sender is service or collector")
	}
	is, err := s.State(ctx)
	var no *Refusal
	if err == nil || !errors.As(err, &no) || no.Code != "sender_not_found" {
		return is, err
	}
	var challenge struct {
		Nonce string `json:"nonce"`
	}
	if err := s.json(ctx, http.MethodPost, "/vor/v1/ingest/challenges", nil, &challenge); err != nil {
		return State{}, err
	}
	text := func(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }
	var keys []record.Value
	for _, k := range s.signers {
		keys = append(keys, record.ObjectValue(text("alg", k.Public().Algorithm()), text("key_id", k.Public().ID()),
			text("public_key", base64.StdEncoding.EncodeToString(k.Public().Raw()))))
	}
	statement, err := record.Sign(record.PrefixKeyChange, record.ObjectValue(text("schema", "aviary-key-change/v1"), text("audience", s.audience),
		text("device_id", s.device), text("nonce", challenge.Nonce), record.Field("keys", record.ArrayValue(keys...)),
		record.Field("previous", record.ArrayValue()), record.Field("ts", record.WholeValue(s.now().UnixMicro()))), s.signers...)
	if err != nil {
		return State{}, err
	}
	var out State
	return out, s.json(ctx, http.MethodPost, "/vor/v1/ingest/senders", map[string]string{"label": label, "sort": sort,
		"statement": base64.StdEncoding.EncodeToString(statement)}, &out)
}

// receipt is the word of Vör for what it holds: the signed header of a block, the hashes of all its entries, and the entries
// of this sender.
type receipt struct {
	Header  string   `json:"header"`
	Hashes  []string `json:"entry_hashes"`
	Entries []string `json:"entries"`
}

type taken struct {
	Held struct {
		Seq  int64  `json:"seq"`
		Hash string `json:"hash"`
	} `json:"held"`
	Receipt json.RawMessage `json:"receipt"`
}

// batch posts records of one stream with a seal over the last one, and gives the receipt.
func (s *Sender) batch(ctx context.Context, lines [][]byte, last place) (json.RawMessage, error) {
	seal, err := record.Seal{DeviceID: s.device, Scope: record.ScopeRun, RunID: last.Stream, Head: last.Hash, Seq: last.Seq,
		Ts: s.now().UnixMicro(), Policy: record.PolicyHybrid}.Sign(s.signers...)
	if err != nil {
		return nil, err
	}
	var body bytes.Buffer
	line := func(v any) {
		b, _ := json.Marshal(v) // strings and numbers only
		body.Write(b)
		body.WriteByte('\n')
	}
	line(map[string]any{"schema": "vor-batch/v1", "device_id": s.device, "stream": last.Stream, "record_schema": record.SchemaService,
		"first": last.Seq - int64(len(lines)) + 1, "records": len(lines), "seals": 1})
	for _, l := range lines {
		body.Write(l)
		body.WriteByte('\n')
	}
	line(map[string]any{"schema": "aviary-seal/v1", "bytes": base64.StdEncoding.EncodeToString(seal)})
	var got taken
	if err := s.ask(ctx, http.MethodPost, "/vor/v1/ingest/batches", "application/x-ndjson", body.Bytes(), &got); err != nil {
		return nil, err
	}
	if got.Held.Seq < last.Seq || got.Held.Seq == last.Seq && got.Held.Hash != last.Hash.String() {
		return nil, fmt.Errorf("%w: it names another record", ErrReceipt)
	}
	return got.Receipt, s.check(ctx, got, last.Stream)
}

// ErrReceipt says that an answer of Vör has no receipt that covers what was sent. Nothing counts as held then.
var ErrReceipt = errors.New("send: the receipt does not hold")

// check holds a receipt against what it has to say: an entry of its block names the held record of the stream. With the ids
// of the keys of Vör it also holds the two signatures against them.
func (s *Sender) check(ctx context.Context, got taken, stream string) error {
	var r receipt
	if json.Unmarshal(got.Receipt, &r) != nil {
		return fmt.Errorf("%w: there is none", ErrReceipt)
	}
	header, err := base64.StdEncoding.DecodeString(r.Header)
	if err != nil {
		return fmt.Errorf("%w: its header cannot be read", ErrReceipt)
	}
	var says record.Value
	if len(s.receiptKeys) > 0 {
		keys, err := s.keysOfVor(ctx)
		if err != nil {
			return err
		}
		if says, err = record.Open(record.PrefixReceipt, header, record.PolicyHybrid, keys); err != nil {
			s.published = nil // the keys may be new ones
			return fmt.Errorf("%w: the given keys did not sign it", ErrReceipt)
		}
	} else if says, err = record.Parse(header, mostAnswer); err != nil {
		return fmt.Errorf("%w: its header cannot be read", ErrReceipt)
	}
	var all []byte
	for _, text := range r.Hashes {
		hash, ok := record.ParseHash(text)
		if !ok {
			return fmt.Errorf("%w: a hash cannot be read", ErrReceipt)
		}
		all = append(all, hash[:]...)
	}
	if entries, _ := says.Get("entries").Text(); entries != record.HashOf(all).String() {
		return fmt.Errorf("%w: the header is of other entries", ErrReceipt)
	}
	for _, line := range r.Entries {
		e, err := record.Parse([]byte(line), record.MaxLine)
		if err != nil || !slices.Contains(r.Hashes, record.HashOf([]byte(line)).String()) {
			continue
		}
		text := func(name string) string { t, _ := e.Get(name).Text(); return t }
		if last, _ := e.Get("last").Whole(); text("kind") == "segment" && text("device_id") == s.device && text("stream") == stream &&
			last == got.Held.Seq && text("head") == got.Held.Hash {
			return nil
		}
	}
	return fmt.Errorf("%w: no entry names the record", ErrReceipt)
}

// keysOfVor asks for the public keys of Vör and takes those whose ids were given. The ids say which keys count, so it does not
// matter who answers.
func (s *Sender) keysOfVor(ctx context.Context) (record.Keys, error) {
	if s.published != nil {
		return s.published, nil
	}
	var all struct {
		Keys []struct {
			Alg    string `json:"alg"`
			Public []byte `json:"public_key"`
		} `json:"keys"`
	}
	if err := s.json(ctx, http.MethodGet, "/vor/v1/keys", nil, &all); err != nil {
		return nil, err
	}
	var out []record.PublicKey
	for _, k := range all.Keys {
		if key, err := record.NewPublicKey(k.Alg, k.Public); err == nil && slices.Contains(s.receiptKeys, key.ID()) {
			out = append(out, key)
		}
	}
	s.published = record.KeysOf(out...)
	return s.published, nil
}

type standing struct {
	Stream  string `json:"stream"`
	Seq     int64  `json:"seq"`
	Hash    string `json:"hash"`
	Forked  bool   `json:"forked"`
	Deleted bool   `json:"deleted"`
}

// heads asks where streams stand. It shows the newest header that this sender has, so that Vör notices when it lost a block.
func (s *Sender) heads(ctx context.Context, streams []string, known string) ([]standing, error) {
	in := map[string]any{"streams": streams}
	if known != "" {
		in["known"] = known
	}
	var out struct {
		Streams []standing `json:"streams"`
	}
	return out.Streams, s.json(ctx, http.MethodPost, "/vor/v1/ingest/senders/"+s.device+"/heads", in, &out)
}
