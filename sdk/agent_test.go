package sdk

import (
	"net"
	"testing"
	"time"

	"reverseproxy/internal/protocol"
)

func TestStopDuringAuthenticationAndRestart(t *testing.T) {
	listener, err := net.Listen("tcp", local)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	a := NewAgent()
	a.Stop()
	for range 2 {
		started := make(chan error, 1)
		go func() { started <- a.Start(token, listener.Addr().String()) }()
		listener.(*net.TCPListener).SetDeadline(time.Now().Add(wait))
		conn, err := listener.Accept()
		if err != nil {
			t.Fatal(err)
		}
		conn.SetDeadline(time.Now().Add(wait))
		if got, err := protocol.ReadMessage(conn); err != nil || got != token {
			conn.Close()
			t.Fatalf("read token: %v", err)
		}
		// Withhold the auth response. Stop must interrupt the read before
		// the five-second handshake timeout, even with concurrent callers.
		stopped := make(chan error, 2)
		for range 2 {
			go func() {
				a.Stop()
				stopped <- nil
			}()
		}
		result(t, stopped)
		result(t, stopped)
		conn.Close()
		if err := result(t, started); err != nil {
			t.Fatalf("Start after Stop: %v", err)
		}
	}
}
