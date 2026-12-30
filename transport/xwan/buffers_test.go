//go:build go1.22

package xwan

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"

	"github.com/metacubex/quic-go"
)

func TestChunkRotationAndCredit(t *testing.T) {
	box := newOutbox(1<<20, 37)
	var streams [3]*outStream
	var want, got [3][]byte
	for i := range streams {
		s := box.open(uint64(i), func() {})
		streams[i] = s
		for _, size := range []int{17, 2047, sendStep + 3, sendStep * 2} {
			part := bytes.Repeat([]byte{byte(i + size)}, size)
			want[i] = append(want[i], part...)
			if n, err := s.Write(part); n != size || err != nil {
				t.Fatalf("write: %d %v", n, err)
			}
			clear(part)
		}
		s.end()
	}
	var buf [symbolSize]byte
	for round := 0; box.waiting(); round++ {
		if round > 400 {
			t.Fatal("queue did not drain")
		}
		for b := box.fill(buf[:0]); len(b) > 0; {
			r, rest, ok, err := nextRecord(b)
			if !ok || err != nil || r.stream >= uint64(len(streams)) || r.offset != uint64(len(got[r.stream])) {
				t.Fatalf("invalid record at round %d: %v", round, err)
			}
			got[r.stream] = append(got[r.stream], r.data...)
			b = rest
		}
		if round == 0 {
			for i := range streams {
				if len(got[i]) != 37 {
					t.Fatalf("stream %d ignored credit", i)
				}
				box.credit(uint64(i+1), 1<<20)
			}
		}
	}
	for i, s := range streams {
		if !bytes.Equal(want[i], got[i]) || s.firstChunk != nil || s.lastChunk != nil || s.nextReady != nil {
			t.Fatalf("stream %d changed data or retained buffers", i)
		}
	}
}

func TestDiscardQueuedChunks(t *testing.T) {
	box := newOutbox(1<<20, 1<<20)
	a, b := box.open(0, func() {}), box.open(1, func() {})
	for _, s := range []*outStream{a, b} {
		if _, err := s.Write(make([]byte, sendStep*3)); err != nil {
			t.Fatal(err)
		}
	}
	box.fill(nil)
	a.abort(7)
	b.drop(io.ErrClosedPipe)
	r, _, ok, err := nextRecord(box.fill(nil))
	if err != nil || !ok || r.kind != recordReset || r.offset != 7 || box.waiting() {
		t.Fatal("queued reset did not drain")
	}
	for _, s := range []*outStream{a, b} {
		if s.firstChunk != nil || s.lastChunk != nil || s.size != 0 || s.nextReady != nil {
			t.Fatal("stream retained discarded data")
		}
	}
}

func TestUDPFragmentScratch(t *testing.T) {
	m := &udpMux{sessions: make(map[uint32]*PacketConn)}
	c, err := m.dial()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	m.send = func(p []byte) error {
		if len(p) > 1200 {
			return &quic.DatagramTooLargeError{MaxDatagramPayloadSize: 1200}
		}
		m.take(bytes.Clone(p))
		return nil
	}
	for _, size := range []int{1, 4096, 23, 65535, 100} {
		data := make([]byte, size)
		for i := range data {
			data[i] = byte(i * 17)
		}
		if n, err := c.WriteTo(data, Addr("localhost:53")); err != nil || n != size {
			t.Fatalf("write: %d %v", n, err)
		}
		select {
		case got := <-c.in:
			if !bytes.Equal(got.data, data) || got.addr != "localhost:53" {
				t.Fatalf("bad packet of size %d", size)
			}
		default:
			t.Fatalf("missing packet of size %d", size)
		}
	}
}

func TestInteractiveFeedbackBudget(t *testing.T) {
	for _, limit := range []int64{0, 100000} {
		f := FeedbackConn(&net.UDPConn{}, limit).(*feedbackConn)
		now := time.Now()
		f.meter.last, f.meter.next, f.meter.target = now, now.Add(3*time.Millisecond), 100000
		f.interactive()
		if bypass := f.delay(now, 80) == 0; bypass != (limit == 0) {
			t.Fatalf("limit %d: bypass=%t", limit, bypass)
		}
		now = now.Add(10 * time.Millisecond)
		f.delay(now, 80)
		if f.delay(now, 80) <= 0 {
			t.Fatal("pacing did not resume")
		}
	}
}
