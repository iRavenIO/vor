// Package clock asks time servers how far the clock of this machine is from theirs. It changes no clock.
package clock

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"time"
)

const (
	packetSize = 48
	// sinceEra is the time between the start of NTP's era (1900) and that of Unix (1970), in seconds.
	sinceEra = 2208988800
	// askFor is how long one source may take.
	askFor = 2 * time.Second
	port   = "123"
)

// ErrAnswer says that a source answered something that is no usable time.
var ErrAnswer = errors.New("clock: the answer of the source is no usable time")

// stamp is a time in NTP's form: seconds since 1900 and a fraction, 32 bits each.
type stamp uint64

func stampOf(t time.Time) stamp {
	secs := uint64(t.Unix() + sinceEra)
	frac := uint64(t.Nanosecond()) << 32 / 1e9
	return stamp(secs<<32 | frac)
}

// time gives the time of a stamp of the era that began in 1900, which ends in 2036. A stamp with the highest bit clear
// is of the era after it.
func (s stamp) time() time.Time {
	secs, frac := int64(s>>32), int64(s&0xffffffff)
	if secs&0x80000000 == 0 {
		secs += 1 << 32
	}
	return time.Unix(secs-sinceEra, frac*1e9>>32)
}

// request makes the packet of a client: version 4, mode 3, and the time of sending as the transmit stamp.
func request(sent stamp) []byte {
	b := make([]byte, packetSize)
	b[0] = 4<<3 | 3
	binary.BigEndian.PutUint64(b[40:], uint64(sent))
	return b
}

// offsetOf reads the answer to a request and gives how far the clock of the source is before ours. sent is the stamp of
// the request, and left and back are our clock when the request left and when the answer came.
func offsetOf(answer []byte, sent stamp, left, back time.Time) (time.Duration, error) {
	if len(answer) < packetSize {
		return 0, ErrAnswer
	}
	leap, version, mode, stratum := answer[0]>>6, answer[0]>>3&7, answer[0]&7, answer[1]
	// Leap 3 is a source whose own clock is not set, and stratum 0 is a word of refusal.
	if mode != 4 || version < 3 || version > 4 || leap == 3 || stratum == 0 || stratum > 15 {
		return 0, ErrAnswer
	}
	// The answer repeats the stamp of the request. One that does not is the answer to something else.
	if stamp(binary.BigEndian.Uint64(answer[24:])) != sent {
		return 0, ErrAnswer
	}
	received, replied := stamp(binary.BigEndian.Uint64(answer[32:])), stamp(binary.BigEndian.Uint64(answer[40:]))
	if received == 0 || replied == 0 || back.Before(left) {
		return 0, ErrAnswer
	}
	t2, t3 := received.time(), replied.time()
	if t3.Before(t2) {
		return 0, ErrAnswer
	}
	return (t2.Sub(left) + t3.Sub(back)) / 2, nil
}

// Dial opens the way to a source. The default goes to UDP port 123 of the name.
type Dial func(ctx context.Context, name string) (net.Conn, error)

func dial(ctx context.Context, name string) (net.Conn, error) {
	var d net.Dialer
	return d.DialContext(ctx, "udp", net.JoinHostPort(name, port))
}

// ask asks one source once.
func ask(ctx context.Context, to Dial, name string, now func() time.Time) (time.Duration, error) {
	ctx, cancel := context.WithTimeout(ctx, askFor)
	defer cancel()
	conn, err := to(ctx, name)
	if err != nil {
		return 0, err
	}
	defer func() { _ = conn.Close() }()
	if until, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(until)
	}
	left := now()
	sent := stampOf(left)
	if _, err := conn.Write(request(sent)); err != nil {
		return 0, err
	}
	answer := make([]byte, 2*packetSize)
	n, err := conn.Read(answer)
	if err != nil {
		return 0, err
	}
	return offsetOf(answer[:n], sent, left, now())
}
