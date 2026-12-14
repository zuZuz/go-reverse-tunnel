package tunnel

import (
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

func pair(t *testing.T) (*net.TCPConn, *net.TCPConn) {
	t.Helper()
	l, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	l.SetDeadline(time.Now().Add(3 * time.Second))
	client, err := net.DialTimeout("tcp", l.Addr().String(), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	client.SetDeadline(time.Now().Add(3 * time.Second))
	server, err := l.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Close() })
	return client.(*net.TCPConn), server
}

func TestHalfClose(t *testing.T) {
	client, a := pair(t)
	target, b := pair(t)
	done := make(chan error, 1)
	go func() { done <- Relay(t.Context(), a, b, time.Second) }()

	for _, step := range []struct {
		from, to *net.TCPConn
		msg      string
	}{{client, target, "request"}, {target, client, "response"}} {
		if _, err := io.WriteString(step.from, step.msg); err != nil {
			t.Fatal(err)
		}
		if err := step.from.CloseWrite(); err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(step.to)
		if err != nil || string(got) != step.msg {
			t.Fatalf("read %q, want %q, err=%v", got, step.msg, err)
		}
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("relay did not finish")
	}
}

func TestIdleTimeoutTracksBothDirections(t *testing.T) {
	const idle = 200 * time.Millisecond
	client, a := pair(t)
	target, b := pair(t)
	done := make(chan error, 1)
	go func() { done <- Relay(t.Context(), a, b, idle) }()

	// Send one-way traffic for longer than the idle interval.
	tick := time.NewTicker(idle / 4)
	defer tick.Stop()
	for range 6 {
		<-tick.C
		if _, err := target.Write([]byte{1}); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(client, make([]byte, 1)); err != nil {
			t.Fatalf("active tunnel timed out: %v", err)
		}
	}
	select {
	case err := <-done:
		var timeout net.Error
		if !errors.As(err, &timeout) || !timeout.Timeout() {
			t.Fatalf("expected idle timeout, got %v", err)
		}
	case <-time.After(5 * idle):
		t.Fatal("idle tunnel stayed open")
	}
}
