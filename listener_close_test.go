package raknet

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestListenerCloseUnblocksCompletedHandshake(t *testing.T) {
	listener, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := (Dialer{}).DialContext(ctx, listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.closeImmediately)
	// Deliberately never Accept: The completed handshake's delivery is blocked
	// until the listener closes, and must leave before incoming is closed.
	var server *Conn
	for server == nil {
		listener.connections.Range(func(_, value any) bool {
			conn := value.(*Conn)
			select {
			case <-conn.connected:
				server = conn
			default:
			}
			return server == nil
		})
		if server != nil {
			break
		}
		select {
		case <-time.After(time.Millisecond):
		case <-ctx.Done():
			t.Fatal("server handshake did not complete")
		}
	}
	t.Cleanup(server.closeImmediately)
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { listener.handshakes.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("completed handshake remained blocked after listener close")
	}
	if _, err := listener.Accept(); !errors.Is(err, ErrListenerClosed) {
		t.Fatalf("Accept after Close returned %v", err)
	}
}
