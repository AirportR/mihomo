//go:build go1.22

package xwan

import (
	"os"
	"sync"
	"sync/atomic"
)

const (
	sendBuffer = 512 << 10 // what one stream may hold that has not been sent yet
	// A writer that waits goes on once this much has been sent. It is little because Xray cuts a
	// half-closed connection that shows no activity for a second.
	sendStep = 32 << 10
)

// outbox holds what the streams have to send through the engine, which takes it a symbol at a
// time, from each stream in turn.
type outbox struct {
	mu          sync.Mutex
	streams     map[uint64]*outStream
	head, tail  *outStream
	stuck       bool   // but for the connection's credit
	sent, limit uint64 // bytes of data of all streams, and how many the receiver allows
	first       uint64 // how many it allows a stream before it has said so
	wake        chan struct{}
	other       atomic.Int64 // bytes that went out besides the engine and have not been paced yet
	err         error
}

func newOutbox(limit, first uint64) *outbox {
	return &outbox{streams: make(map[uint64]*outStream), limit: limit, first: first, wake: make(chan struct{}, 1)}
}

type outStream struct {
	box                   *outbox
	id                    uint64
	firstChunk, lastChunk *outChunk
	nextReady             *outStream
	size                  int
	off                   uint64
	limit                 uint64
	ended                 bool
	aborted               bool
	code                  uint64
	queued                bool
	err                   error
	done                  func() // called once nothing more will be sent
	room                  chan struct{}
	writing               sync.Mutex
	dead                  deadline
}

func (o *outbox) open(id uint64, done func()) *outStream {
	s := &outStream{box: o, id: id, limit: o.first, done: done, room: make(chan struct{}, 1)}
	o.mu.Lock()
	defer o.mu.Unlock()
	if s.err = o.err; s.err == nil {
		o.streams[id] = s
	}
	return s
}

func signal(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

// may tells whether the stream has something to send, the connection's credit aside.
func (s *outStream) may() bool {
	return s.err == nil && (s.aborted || s.size > 0 && s.off < s.limit || s.size == 0 && s.ended)
}

func (s *outStream) push() {
	if !s.queued && s.may() {
		s.box.enqueue(s)
		s.box.stuck = false
		signal(s.box.wake)
	}
}

func (o *outbox) enqueue(s *outStream) {
	if o.tail == nil {
		o.head = s
	} else {
		o.tail.nextReady = s
	}
	o.tail, s.queued = s, true
}

// finish forgets the stream.
func (s *outStream) finish(err error) {
	if s.err != nil {
		return
	}
	s.err = err
	s.discard()
	delete(s.box.streams, s.id)
	signal(s.room)
	go s.done()
}

func (s *outStream) Write(p []byte) (n int, err error) {
	s.writing.Lock()
	defer s.writing.Unlock()
	for {
		s.box.mu.Lock()
		if s.err != nil || s.ended {
			err = s.err
			if s.ended {
				err = os.ErrClosed
			}
			s.box.mu.Unlock()
			return n, err
		}
		if take := min(len(p)-n, sendBuffer-s.size); take > 0 {
			s.add(p[n : n+take])
			n += take
			s.push()
		}
		s.box.mu.Unlock()
		if n == len(p) {
			return n, nil
		}
		select {
		case <-s.room:
		case <-s.dead.wait():
			return n, os.ErrDeadlineExceeded
		}
	}
}

const smallChunkSize = 2048

type outChunk struct {
	data  []byte
	start int
	next  *outChunk
}

var smallChunks = sync.Pool{New: func() any { return &outChunk{data: make([]byte, 0, smallChunkSize)} }}
var bulkChunks = sync.Pool{New: func() any { return &outChunk{data: make([]byte, 0, sendStep)} }}

func (s *outStream) add(p []byte) {
	s.size += len(p)
	for len(p) > 0 {
		c := s.lastChunk
		if c == nil || len(c.data) == cap(c.data) {
			pool := &bulkChunks
			if len(p) <= smallChunkSize && c == nil {
				pool = &smallChunks
			}
			c = pool.Get().(*outChunk)
			if s.lastChunk == nil {
				s.firstChunk = c
			} else {
				s.lastChunk.next = c
			}
			s.lastChunk = c
		}
		k := min(len(p), cap(c.data)-len(c.data))
		c.data = append(c.data, p[:k]...)
		p = p[k:]
	}
}

func (s *outStream) popChunk() {
	c := s.firstChunk
	s.firstChunk = c.next
	if s.firstChunk == nil {
		s.lastChunk = nil
	}
	c.next, c.start, c.data = nil, 0, c.data[:0]
	if cap(c.data) == smallChunkSize {
		smallChunks.Put(c)
	} else {
		bulkChunks.Put(c)
	}
}

func (s *outStream) discard() {
	for s.firstChunk != nil {
		s.popChunk()
	}
	s.size = 0
}

// end lets the stream end after what has been written.
func (s *outStream) end() {
	s.box.mu.Lock()
	defer s.box.mu.Unlock()
	if !s.ended {
		s.ended = true
		signal(s.room)
		s.push()
	}
}

// abort drops what has not been sent and tells the receiver so. A stream that has ended is left
// alone: all of it still arrives.
func (s *outStream) abort(code uint64) {
	s.box.mu.Lock()
	defer s.box.mu.Unlock()
	if s.err == nil && !s.ended {
		s.ended, s.aborted, s.code = true, true, code
		s.discard()
		signal(s.room)
		s.push()
	}
}

// drop is for a receiver that wants no more.
func (s *outStream) drop(err error) {
	s.box.mu.Lock()
	defer s.box.mu.Unlock()
	s.finish(err)
}

// put appends one record to a symbol.
func (s *outStream) put(b []byte) []byte {
	if s.aborted {
		b = appendRecordHead(b, s.id, recordReset, s.code)
		s.finish(os.ErrClosed)
		return b
	}
	start := len(b)
	b = appendRecordHead(b, s.id, recordData, s.off)
	n := min(uint64(s.size), s.limit-s.off, s.box.limit-s.box.sent, uint64(symbolSize-len(b)-2))
	last := s.ended && n == uint64(s.size)
	if n == 0 && !last {
		return b[:start]
	}
	if last {
		b = appendRecordHead(b[:start], s.id, recordEnd, s.off)
	}
	b = be.AppendUint16(b, uint16(n))
	s.off += n
	s.box.sent += n
	s.size -= int(n)
	for n > 0 {
		c := s.firstChunk
		k := min(int(n), len(c.data)-c.start)
		b = append(b, c.data[c.start:c.start+k]...)
		c.start += k
		n -= uint64(k)
		if c.start == len(c.data) {
			s.popChunk()
		}
	}
	if s.size <= sendBuffer-sendStep {
		signal(s.room)
	}
	if last {
		s.finish(os.ErrClosed)
	}
	return b
}

func (o *outbox) waiting() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.head != nil && !o.stuck
}

// fill appends records to an empty symbol until it is full or nothing is left.
func (o *outbox) fill(b []byte) []byte {
	o.mu.Lock()
	defer o.mu.Unlock()
	// Visit each ready stream at most once per symbol.
	for last := o.tail; o.head != nil && symbolSize-len(b) > maxRecordHead; {
		s := o.head
		o.head, s.nextReady, s.queued = s.nextReady, nil, false
		if o.head == nil {
			o.tail = nil
		}
		if s.may() {
			b = s.put(b)
		}
		if s.may() {
			o.enqueue(s)
		}
		if s == last {
			break
		}
	}
	o.stuck = len(b) == 0
	return b
}

// credit takes what the receiver allows: to stream id-1, or for 0 to all together.
func (o *outbox) credit(id, limit uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if id == 0 {
		if limit > o.limit {
			o.limit, o.stuck = limit, false
			signal(o.wake)
		}
	} else if s := o.streams[id-1]; s != nil && limit > s.limit {
		s.limit = limit
		s.push()
	}
}

func (o *outbox) fail(err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.err = err
	for o.head != nil {
		s := o.head
		o.head, s.nextReady, s.queued = s.nextReady, nil, false
	}
	o.tail = nil
	for _, s := range o.streams {
		s.finish(err)
	}
}
