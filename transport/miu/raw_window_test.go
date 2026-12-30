package miu

import (
	"bytes"
	"net"
	"testing"
)

type windowReader struct {
	net.Conn
	src *bytes.Reader
}

func (r windowReader) Read(p []byte) (int, error) { return r.src.Read(p) }

func TestRawWindowGrowth(t *testing.T) {
	var w rawWindow
	defer w.release()
	if initialReadSize < maxBatch+2*frameHead || initialReadSize <= maxInnerRecord+5 {
		t.Fatal("initial buffer cannot hold a framed batch or a partial record")
	}
	src := windowReader{src: bytes.NewReader(bytes.Repeat([]byte{0xac}, rawReadSize+101))}
	for read := 0; read < rawReadSize; {
		b, n, err := w.read(src, 0)
		if len(b) != initialReadSize || err != nil || n != initialReadSize {
			t.Fatalf("initial read: size=%d n=%d err=%v", len(b), n, err)
		}
		read += n
	}
	prefix := []byte{23, 3, 3, 0, 101}
	copy(*w.ptr, prefix)
	b, n, err := w.read(src, len(prefix))
	if err != nil || n != 101 || len(b) != rawReadSize || !bytes.Equal(b[:len(prefix)], prefix) ||
		!bytes.Equal(b[len(prefix):len(prefix)+n], bytes.Repeat([]byte{0xac}, 101)) {
		t.Fatal("partial record changed during growth")
	}
	w.release()
	if w.ptr != nil || w.total != 0 {
		t.Fatal("window retained state")
	}
}
