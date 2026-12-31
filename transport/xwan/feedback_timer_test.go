//go:build go1.25

package xwan

import (
	"testing"
	"time"
)

func TestFeedbackWriteTimer(t *testing.T) {
	bubble(t, func(t *testing.T) {
		f := FeedbackConn(nil, 0).(*feedbackConn)
		f.meter.target = 100000
		f.waitForWrite(time.Millisecond)
		timer := f.writeTimer.Load()
		for i := 0; i < 5; i++ {
			start := time.Now()
			go func() {
				time.Sleep(time.Millisecond)
				f.interactive()
			}()
			f.waitForWrite(4 * time.Millisecond)
			if time.Since(start) != time.Millisecond {
				t.Fatal("missed interactive wake-up")
			}
			f.waitForWrite(4 * time.Millisecond)
			if time.Since(start) != 5*time.Millisecond || timer == nil || f.writeTimer.Load() != timer {
				t.Fatal("stale tick or replaced timer")
			}
		}
	})
}

func TestLimitedFeedbackPacing(t *testing.T) {
	bubble(t, func(t *testing.T) {
		server, client := newLink(0, time.Millisecond, 100e6)
		defer server.Close()
		defer client.Close()
		f := FeedbackConn(client, 216000).(*feedbackConn)
		f.meter.observe(time.Now(), 1200)
		time.Sleep(20 * time.Millisecond)
		f.meter.observe(time.Now(), 256<<10)
		if f.meter.target != 216000 {
			t.Fatalf("unexpected feedback rate %d", f.meter.target)
		}
		start := time.Now()
		f.meter.next = start
		for i := 0; i < 8; i++ {
			f.interactive()
			if _, err := f.WriteTo(make([]byte, 80), server.addr); err != nil {
				t.Fatal(err)
			}
			if elapsed := time.Since(start); elapsed != time.Duration(i)*4*time.Millisecond {
				t.Fatalf("packet %d sent after %s", i, elapsed)
			}
		}
	})
}

func TestFeedbackHoldTimer(t *testing.T) {
	bubble(t, func(t *testing.T) {
		f := FeedbackConn(nil, 0).(*feedbackConn)
		f.queued.Store(maxQueued)
		f.waiting.Store(true)
		start := time.Now()
		f.hold()
		timer := f.roomTimer.Load()
		if timer == nil || f.queued.Load() != 0 || time.Since(start) != 2*time.Millisecond {
			t.Fatal("idle reader did not resume")
		}
		f.waiting.Store(false)
		for i := 0; i < 4; i++ {
			f.queued.Store(maxQueued)
			start = time.Now()
			go func() {
				time.Sleep(250 * time.Microsecond)
				for j := 0; j < maxQueued/2; j++ {
					f.took()
				}
			}()
			f.hold()
			if f.roomTimer.Load() != timer || time.Since(start) != 250*time.Microsecond {
				t.Fatal("missed room wake-up or failed to reuse timer")
			}
		}
		f.queued.Store(maxQueued)
		start = time.Now()
		f.hold()
		if time.Since(start) != 50*time.Millisecond || f.roomTimer.Load() != timer {
			t.Fatal("stalled reader passed at wrong time")
		}
	})
}
