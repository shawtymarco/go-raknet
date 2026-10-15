package raknet_test

import (
	"net"
	"strings"
	"testing"

	"github.com/sandertv/go-raknet"
)

// Keep transport tests independent of public servers and fixed local ports.
func localTestListener(t *testing.T) *raknet.Listener {
	t.Helper()
	l, err := raknet.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l.PongData([]byte("MCPE;local transport test"))
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			_ = conn.Close()
			<-conn.(*raknet.Conn).Context().Done()
		}
	}()
	t.Cleanup(func() { _ = l.Close(); <-done })
	return l
}

func TestPing(t *testing.T) {
	addr := localTestListener(t).Addr().String()
	const prefix = "MCPE"

	data, err := raknet.Ping(addr)
	if err != nil {
		t.Fatalf("error pinging %v: %v", addr, err)
	}
	str := string(data)
	if !strings.HasPrefix(str, prefix) {
		t.Fatalf("ping data should have prefix %v, but got %v", prefix, str)
	}
}

func TestPingWithCustomDialer(t *testing.T) {
	addr := localTestListener(t).Addr().String()
	const prefix = "MCPE"

	localDialAddr, err := net.ResolveUDPAddr("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("error resolving local dial address: %v", err)
	}

	dialer := raknet.Dialer{
		UpstreamDialer: &net.Dialer{
			LocalAddr: localDialAddr,
		},
	}

	data, err := dialer.Ping(addr)
	if err != nil {
		t.Fatalf("error pinging %v: %v", addr, err)
	}
	str := string(data)
	if !strings.HasPrefix(str, prefix) {
		t.Fatalf("ping data should have prefix %v, but got %v", prefix, str)
	}
}

func TestDial(t *testing.T) {
	addr := localTestListener(t).Addr().String()

	conn, err := raknet.Dial(addr)
	if err != nil {
		t.Fatalf("error connecting to %v: %v", addr, err)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("error closing connection: %v", err)
	}
}

func TestDialWithCustomDialer(t *testing.T) {
	addr := localTestListener(t).Addr().String()

	localDialAddr, err := net.ResolveUDPAddr("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("error resolving local dial address: %v", err)
	}

	dialer := raknet.Dialer{
		UpstreamDialer: &net.Dialer{
			LocalAddr: localDialAddr,
		},
	}
	conn, err := dialer.Dial(addr)
	if err != nil {
		t.Fatalf("error connecting to %v: %v", addr, err)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("error closing connection: %v", err)
	}
}
