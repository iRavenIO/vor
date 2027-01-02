// vor-send keeps a sealed log of a service or an agent, and brings it to Vör. It reads one event a line on standard input.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/vor/send"
)

const usage = `vor-send keeps a sealed log of a service or an agent, and brings it to Vör.

  vor-send enrol   makes this sender known to Vör. Somebody has to approve it there
  vor-send keys    prints the id of the sender and its two key ids, to compare before the approval
  vor-send run     reads one event a line on standard input, and sends it

Each takes --dir. enrol and run also take --address and --token-file. "vor-send <command> -h" lists the rest.
Licensed under Apache-2.0.
`

// Exit codes.
const (
	good     = 0
	failed   = 1
	misused  = 2
	leftOver = 3
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

type options struct {
	dir, address, audience, tokenFile, source, label, sort string
	wait                                                   time.Duration
	vorKeys                                                []string
}

func run(ctx context.Context, args []string, in io.Reader, out, said io.Writer) int {
	if len(args) == 0 || args[0] != "enrol" && args[0] != "keys" && args[0] != "run" {
		_, _ = io.WriteString(said, usage)
		return misused
	}
	var o options
	flags := flag.NewFlagSet("vor-send "+args[0], flag.ContinueOnError)
	flags.SetOutput(said)
	flags.StringVar(&o.dir, "dir", "", "the `folder` of the log and its keys")
	if args[0] != "keys" {
		flags.StringVar(&o.address, "address", "", "the base `address` of the installation")
		flags.StringVar(&o.audience, "audience", "", "the public base `address`, when --address is another one")
		flags.StringVar(&o.tokenFile, "token-file", "", "the `file` with the token; it is read for each request")
	}
	switch args[0] {
	case "enrol":
		flags.StringVar(&o.label, "label", "vor-send", "the `name` that people see")
		flags.StringVar(&o.sort, "sort", "service", "service, or collector for the events of other systems")
	case "run":
		flags.StringVar(&o.source, "source", "", "the `system` whose acts these are, for a line that names none")
		flags.DurationVar(&o.wait, "wait", 30*time.Second, "how long to go on sending after the last line")
		flags.Func("vor-key", "the `id` of a key of Vör, from its owner; give both, and a receipt counts only with their signatures", func(id string) error {
			o.vorKeys = append(o.vorKeys, id)
			return nil
		})
	}
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return good
		}
		return misused
	}
	if o.dir == "" || flags.NArg() > 0 || args[0] != "keys" && (o.address == "" || o.tokenFile == "") {
		_, _ = fmt.Fprintln(said, "vor-send: --dir is needed, and --address and --token-file for enrol and run")
		return misused
	}
	s, err := send.Open(o.dir, o.address, send.TokenFile(o.tokenFile), send.Options{Source: o.source, Audience: o.audience, ReceiptKeys: o.vorKeys,
		Problem: func(err error) { _, _ = fmt.Fprintln(said, "vor-send: not sent yet:", err) }})
	if err != nil {
		_, _ = fmt.Fprintln(said, "vor-send:", err)
		return failed
	}
	defer func() { _ = s.Close() }()
	switch args[0] {
	case "keys":
		tell(out, s)
	case "enrol":
		is, err := s.Enrol(ctx, o.label, o.sort)
		if err != nil {
			_, _ = fmt.Fprintln(said, "vor-send:", err)
			return failed
		}
		_, _ = fmt.Fprintf(out, "sender %s is %s\n", is.ID, is.State)
		tell(out, s)
	default:
		return feed(ctx, s, in, said, o.wait)
	}
	return good
}

func tell(out io.Writer, s *send.Sender) {
	_, _ = fmt.Fprintln(out, "device", s.DeviceID())
	for _, id := range s.KeyIDs() {
		_, _ = fmt.Fprintln(out, "key", id)
	}
}

// group is the most lines that go to the disk in one write.
const group = 500

// feed writes each line to the log and sends meanwhile. After the last line it goes on sending for a time.
func feed(ctx context.Context, s *send.Sender, in io.Reader, said io.Writer, wait time.Duration) int {
	sending, stop := context.WithCancel(ctx)
	ended := make(chan error, 1)
	go func() { ended <- s.Run(sending) }()
	code := good
	stopped := s.Stopped()
	lines, number := make(chan []byte, group), 0
	go read(lines, in)
	open, ending := true, false
	for open && code != failed {
		var events []send.Event
		take := func(line []byte, ok bool) {
			if !ok {
				open = false
				return
			}
			number++
			if len(bytes.TrimSpace(line)) == 0 {
				return
			}
			e, err := event(line)
			if err != nil {
				_, _ = fmt.Fprintf(said, "vor-send: line %d is no event: %v\n", number, err)
				code = leftOver
				return
			}
			events = append(events, e)
		}
		select {
		case line, ok := <-lines:
			take(line, ok)
		case <-ctx.Done():
			// What was read already goes to the disk.
			ending = true
		}
		for more := true; more && open && len(events) < group; {
			select {
			case line, ok := <-lines:
				take(line, ok)
			default:
				more = false
				open = open && !ending
			}
		}
		if err := keep(s, events); err != nil {
			_, _ = fmt.Fprintf(said, "vor-send: up to line %d: %v\n", number, err)
			if !errors.Is(err, record.ErrRefused) {
				code = failed
				continue
			}
			code = leftOver
		}
	}
	stop()
	if err := <-ended; err != nil {
		_, _ = fmt.Fprintln(said, "vor-send:", err)
		code = failed
	}
	if code != failed && ctx.Err() == nil {
		last, done := context.WithTimeout(ctx, wait)
		_ = s.Flush(last)
		done()
	}
	n, err := s.Waiting()
	if err != nil {
		_, _ = fmt.Fprintln(said, "vor-send:", err)
		return failed
	}
	for stream, is := range s.Stopped() {
		if _, before := stopped[stream]; before {
			continue
		}
		_, _ = fmt.Fprintf(said, "vor-send: Vör takes no more of the stream %s (%s). Its records from %d on are only in the folder\n", stream, is.Code, is.From)
		if code == good {
			code = leftOver
		}
	}
	if n > 0 {
		_, _ = fmt.Fprintf(said, "vor-send: %d records have no receipt yet. They are in the folder, and the next run sends them\n", n)
		if code == good {
			code = leftOver
		}
	}
	return code
}

// keep writes events to the log. When one of them cannot be a record the others are written all the same.
func keep(s *send.Sender, events []send.Event) error {
	err := s.Append(events...)
	if err == nil || len(events) == 1 || !errors.Is(err, record.ErrRefused) {
		return err
	}
	var refused []error
	for _, e := range events {
		if err := s.Append(e); err != nil {
			refused = append(refused, err)
			if !errors.Is(err, record.ErrRefused) {
				return err
			}
		}
	}
	return errors.Join(refused...)
}

// read gives the lines of in. One that is longer than a record can be is given cut off, so that it is refused and not held
// in memory.
func read(out chan<- []byte, in io.Reader) {
	defer close(out)
	lines := bufio.NewReaderSize(in, 2*record.MaxRecord)
	for {
		line, err := lines.ReadSlice('\n')
		one := bytes.Clone(line)
		for errors.Is(err, bufio.ErrBufferFull) {
			_, err = lines.ReadSlice('\n')
		}
		if len(one) > 0 {
			out <- one
		}
		if err != nil {
			return
		}
	}
}

// event reads one line. A member that it does not know is an error: it would be lost.
func event(line []byte) (send.Event, error) {
	var is struct {
		Action   string          `json:"action"`
		Outcome  string          `json:"outcome"`
		Ts       json.RawMessage `json:"ts"`
		Source   string          `json:"source"`
		SourceID string          `json:"source_id"`
		Trust    string          `json:"trust"`
		Actor    *struct {
			Kind      string `json:"kind"`
			ID        string `json:"id"`
			VouchedBy string `json:"vouched_by"`
			VoucherID string `json:"voucher_id"`
		} `json:"actor"`
		Targets []struct {
			Type string `json:"type"`
			ID   string `json:"id"`
		} `json:"targets"`
		Attrs json.RawMessage `json:"attrs"`
	}
	d := json.NewDecoder(bytes.NewReader(line))
	d.DisallowUnknownFields()
	if err := d.Decode(&is); err != nil {
		return send.Event{}, err
	}
	if _, err := d.Token(); !errors.Is(err, io.EOF) {
		return send.Event{}, errors.New("there is more than one value")
	}
	out := send.Event{Action: is.Action, Outcome: is.Outcome, Source: is.Source, SourceID: is.SourceID, Trust: is.Trust}
	if len(is.Ts) > 0 && string(is.Ts) != "null" {
		var micro int64
		var text string
		switch {
		case json.Unmarshal(is.Ts, &micro) == nil:
			out.Ts = time.UnixMicro(micro)
		case json.Unmarshal(is.Ts, &text) == nil:
			at, err := time.Parse(time.RFC3339, text)
			if err != nil {
				return out, errors.New("ts is no time")
			}
			out.Ts = at
		default:
			return out, errors.New("ts is no time")
		}
	}
	if a := is.Actor; a != nil {
		out.Actor = &record.Actor{Kind: a.Kind, ID: a.ID, VouchedBy: a.VouchedBy, VoucherID: a.VoucherID}
	}
	for _, t := range is.Targets {
		out.Targets = append(out.Targets, record.Target{Type: t.Type, ID: t.ID})
	}
	if len(is.Attrs) > 0 && string(is.Attrs) != "null" {
		attrs, err := record.ParsePlain(is.Attrs, record.MaxRecord)
		if err != nil {
			return out, fmt.Errorf("attrs: %w", err)
		}
		out.Attrs = attrs
	}
	return out, nil
}
