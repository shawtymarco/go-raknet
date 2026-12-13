package raknet

import (
	"testing"
	"time"
)

// A connection whose packets are never read must be closed once its queue is full. Waiting for
// space would stop the read loop that every connection of the Listener shares.
func TestListenerClosesConnWithFullReceiveQueue(t *testing.T) {
	conn := malformedTestConn(t)
	l := conn.handler.(listenerConnectionHandler).l
	l.connections.Store(resolve(conn.raddr), conn)

	const limit = 4096
	result := make(chan error, 1)
	go func() {
		for seq := range uint24(limit) {
			if err := l.handle(datagram(seq, &packet{content: []byte{0xfe}}), conn.raddr); err != nil {
				t.Errorf("handle() rejected packet %d of %d: %v", seq+1, limit, err)
				break
			}
		}
		result <- l.handle(datagram(limit, &packet{content: []byte{0xfe}}), conn.raddr)
	}()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("handle() accepted a packet beyond the receive queue")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a full receive queue blocked the read loop")
	}
	if conn.ctx.Err() == nil {
		t.Fatal("the connection with a full receive queue is still open")
	}
	if _, ok := l.connections.Load(resolve(conn.raddr)); ok {
		t.Fatal("the listener still tracks the closed connection")
	}
}

// Reading must make room again: the limit is on unread packets, not on packets received.
func TestReceiveQueueReusesReadSpace(t *testing.T) {
	conn := malformedTestConn(t)
	for seq := range uint24(3 * 4096) {
		if err := conn.receive(datagram(seq, &packet{content: []byte{0xfe, byte(seq)}})); err != nil {
			t.Fatalf("receive() packet %d: %v", seq, err)
		}
		if b, err := conn.ReadPacket(); err != nil || b[1] != byte(seq) {
			t.Fatalf("ReadPacket() %d = %v, %v", seq, b, err)
		}
	}
}
