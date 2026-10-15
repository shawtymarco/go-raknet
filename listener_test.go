package raknet_test

import (
	"fmt"
	"github.com/sandertv/go-raknet"
	"testing"
	"time"
)

func TestListen(t *testing.T) {
	l, err := raknet.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	dialDone := make(chan error, 1)
	go func() {
		conn, err := raknet.Dial(l.Addr().String())
		if err == nil {
			err = conn.Close()
			<-conn.Context().Done()
		}
		dialDone <- err
	}()
	c := make(chan error, 1)
	go accept(l, c)
	t.Cleanup(func() {
		if err := <-dialDone; err != nil {
			t.Error(err)
		}
	})

	select {
	case err := <-c:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(time.Second * 3):
		t.Errorf("accepting connection took longer than 3 seconds")
	}
}

func accept(l *raknet.Listener, c chan error) {
	conn, err := l.Accept()
	if err != nil {
		c <- fmt.Errorf("error accepting connection: %v", err)
		return
	}
	c <- nil
	_ = conn.Close()
	<-conn.(*raknet.Conn).Context().Done()
}
