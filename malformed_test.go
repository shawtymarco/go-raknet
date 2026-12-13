package raknet

import (
	"bytes"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"
)

// malformedTestConn returns a Conn with a listener's limits and no goroutines or socket.
func malformedTestConn(tb testing.TB) *Conn {
	tb.Helper()
	l := &Listener{conf: ListenConfig{ErrorLog: slog.New(slog.NewTextHandler(io.Discard, nil))}, closed: make(chan struct{})}
	conn := newConn(discardPacketConn{}, &net.UDPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 19132}, maxMTUSize, listenerConnectionHandler{l: l})
	tb.Cleanup(conn.cancelFunc)
	return conn
}

type discardPacketConn struct{ net.PacketConn }

func (discardPacketConn) WriteTo(b []byte, _ net.Addr) (int, error) { return len(b), nil }
func (discardPacketConn) LocalAddr() net.Addr                       { return &net.UDPAddr{} }

// datagram encodes pk in a datagram with the sequence number passed.
func datagram(seq uint24, pk *packet) []byte {
	buf := new(bytes.Buffer)
	buf.WriteByte(bitFlagDatagram | bitFlagNeedsBAndAS)
	writeUint24(buf, seq)
	pk.write(buf)
	return buf.Bytes()
}

// A split packet without fragments is malformed. It must close only its own connection: the read
// loop that handles it is shared by every connection of the Listener.
func TestReceiveRejectsZeroSplitCount(t *testing.T) {
	conn := malformedTestConn(t)
	if err := conn.receive(datagram(0, &packet{split: true, content: []byte{1}})); err == nil {
		t.Fatal("receive() accepted a split packet with a split count of zero")
	}
}

// A datagram far ahead of the window must be rejected without scanning the gap it opens.
func TestReceiveRejectsDistantDatagram(t *testing.T) {
	conn := malformedTestConn(t)
	start := time.Now()
	if err := conn.receive(datagram(1<<20, &packet{content: []byte{1}})); err == nil {
		t.Fatal("receive() accepted a datagram beyond the window")
	}
	if n := len(conn.win.queue); n > maxWindowSize {
		t.Fatalf("the window tracks %d datagrams, want at most %d", n, maxWindowSize)
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("receive() took %v", elapsed)
	}
}

// A dialer has no window limit, but must bound the gap it reports as missing.
func TestMissingBoundsScan(t *testing.T) {
	win := newDatagramWindow()
	win.add(1 << 20)
	if n := len(win.missing(0)); n > maxWindowSize {
		t.Fatalf("missing() returned %d indices, want at most %d", n, maxWindowSize)
	}
}

// FuzzReceive covers datagrams a peer may send before it is authenticated.
func FuzzReceive(f *testing.F) {
	f.Add(datagram(0, &packet{content: []byte{1}}))
	f.Add(datagram(0, &packet{split: true, splitCount: 2, content: []byte{1}}))
	f.Add(datagram(0, &packet{reliability: reliabilityReliableOrdered, content: []byte{1}}))
	f.Add([]byte{bitFlagDatagram | bitFlagACK, 0, 1, packetRange, 0, 0, 0, 5, 0, 0})
	f.Add([]byte{bitFlagDatagram | bitFlagNACK, 0, 1, packetSingle, 0, 0, 0})
	f.Fuzz(func(t *testing.T, b []byte) {
		conn := malformedTestConn(t)
		// A repeat covers duplicates of whatever the first pass stored.
		for range 2 {
			_ = conn.receive(b)
		}
	})
}
