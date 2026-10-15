package raknet

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/sandertv/go-raknet/internal/message"
)

func TestOfflinePacketsDoNotRefreshActivity(t *testing.T) {
	for _, id := range []byte{message.IDUnconnectedPing, message.IDUnconnectedPingOpenConnections, message.IDOpenConnectionRequest1, message.IDOpenConnectionRequest2, 0x00} {
		t.Run(fmt.Sprintf("%#x", id), func(t *testing.T) {
			conn := &Conn{}
			last := time.Now().Add(-time.Minute)
			conn.lastActivity.Store(&last)
			if err := conn.receive([]byte{id}); err != nil {
				t.Fatal(err)
			}
			if !conn.lastActivity.Load().Equal(last) {
				t.Fatalf("offline packet %#x extended the existing connection's lifetime", id)
			}
		})
	}
}

func TestConnectedPacketsRefreshActivity(t *testing.T) {
	for name, data := range map[string][]byte{
		"ack":      {bitFlagDatagram | bitFlagACK, 0, 0},
		"nack":     {bitFlagDatagram | bitFlagNACK, 0, 0},
		"datagram": {bitFlagDatagram, 0, 0, 0},
	} {
		t.Run(name, func(t *testing.T) {
			conn := &Conn{win: newDatagramWindow(), retransmission: newRecoveryQueue()}
			last := time.Now().Add(-time.Minute)
			conn.lastActivity.Store(&last)
			if err := conn.receive(data); err != nil {
				t.Fatal(err)
			}
			if !conn.lastActivity.Load().After(last) {
				t.Fatal("connected traffic did not refresh activity")
			}
		})
	}
}

func TestIdleExpiryRemainsBoundedAfterPacketLoss(t *testing.T) {
	now := time.Now()
	conn := &Conn{retransmission: newRecoveryQueue()}
	// A retry has an inflated delay, but it is not a response from the peer.
	conn.retransmission.delays[now] = time.Minute
	last := now.Add(-maxConnIdleTime - time.Millisecond)
	conn.lastActivity.Store(&last)
	if !conn.idleExpired(now) {
		t.Fatal("retransmissions retained a silent connection beyond the idle limit")
	}
	last = now.Add(-20 * time.Second)
	conn.lastActivity.Store(&last)
	if conn.idleExpired(now) {
		t.Fatal("adaptive timeout expired before the idle limit on a slow connection")
	}
	conn.retransmission.delays[now] = 50 * time.Millisecond
	if !conn.idleExpired(now) {
		t.Fatal("normal low-latency timeout no longer expires promptly")
	}
	last = now.Add(-time.Second)
	conn.lastActivity.Store(&last)
	if conn.idleExpired(now) {
		t.Fatal("recent connected traffic did not preserve the live connection")
	}
}

type reconnectDialer struct {
	conn net.Conn
}

func (d *reconnectDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	if d.conn == nil {
		var err error
		d.conn, err = (&net.Dialer{}).DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
	}
	return d.conn, nil
}

func TestSameEndpointReconnectAfterAbruptClose(t *testing.T) {
	listener, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	accepted := make(chan *Conn, 2)
	acceptDone := make(chan struct{})
	go func() {
		defer close(acceptDone)
		for range 2 {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			accepted <- conn.(*Conn)
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		<-acceptDone
		listener.connections.Range(func(_, value any) bool {
			value.(*Conn).closeImmediately()
			return true
		})
	})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
	defer cancel()
	firstSocket := &reconnectDialer{}
	first, err := (Dialer{UpstreamDialer: firstSocket}).DialContext(ctx, listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(first.closeImmediately)
	var original *Conn
	select {
	case original = <-accepted:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	local := firstSocket.conn.LocalAddr().(*net.UDPAddr)
	// Lose the UDP socket without delivering a RakNet disconnect, as when the
	// client leaves a broken connection and reuses its local/NAT endpoint.
	_ = firstSocket.conn.Close()
	first.closeImmediately()
	raw, err := net.DialUDP("udp", local, listener.Addr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	request, _ := (&message.OpenConnectionRequest1{ClientProtocol: protocolVersion, MTU: 1200}).MarshalBinary()
	ping, _ := (&message.UnconnectedPing{ClientGUID: -1}).MarshalBinary()
	probeCtx, stopProbes := context.WithCancel(ctx)
	probesDone := make(chan struct{})
	go func() {
		defer close(probesDone)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				_, _ = raw.Write(ping)
				_, _ = raw.Write(request)
			case <-probeCtx.Done():
				return
			}
		}
	}()
	defer func() { stopProbes(); <-probesDone }()
	// The existing graceful close may take five more seconds after idle expiry.
	_ = raw.SetReadDeadline(time.Now().Add(maxConnIdleTime + 7*time.Second))
	buffer := make([]byte, 1500)
	started := time.Now()
	for {
		n, err := raw.Read(buffer)
		if err != nil {
			t.Fatalf("reconnect requests could not escape the retained session: %v (idle=%s rtt=%s closing=%d)", err, time.Since(*original.lastActivity.Load()), time.Duration(original.rtt.Load()), original.closing.Load())
		}
		if n > 0 && buffer[0] == message.IDOpenConnectionReply1 {
			break
		}
	}
	stopProbes()
	<-probesDone
	_ = raw.SetReadDeadline(time.Time{})
	select {
	case <-original.Context().Done():
	default:
		t.Fatal("old connection was still alive when reconnect began")
	}
	second, err := (Dialer{UpstreamDialer: &reconnectDialer{conn: raw}}).DialContext(ctx, listener.Addr().String())
	if err != nil {
		t.Fatalf("same-endpoint reconnect failed: %v", err)
	}
	t.Cleanup(second.closeImmediately)
	var replacement *Conn
	select {
	case replacement = <-accepted:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if replacement == original || replacement.RemoteAddr().String() != original.RemoteAddr().String() {
		t.Fatal("test did not replace the connection at the same UDP endpoint")
	}
	payload := []byte{0xfe, 1, 2, 3}
	if _, err := second.Write(payload); err != nil {
		t.Fatal(err)
	}
	received := make(chan []byte, 1)
	go func() { data, _ := replacement.ReadPacket(); received <- data }()
	select {
	case data := <-received:
		if !bytes.Equal(data, payload) {
			t.Fatalf("replacement received %x, want %x", data, payload)
		}
	case <-ctx.Done():
		t.Fatal("replacement could not receive application data")
	}
	t.Logf("same-endpoint reconnect completed after %s while probes continued", time.Since(started))
}
