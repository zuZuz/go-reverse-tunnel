package sdk

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"reverseproxy/internal/gateway"
)

const (
	local = "127.0.0.1:0"
	token = "test-token"
	wait  = 3 * time.Second
)

func startGateway(t *testing.T) (*gateway.Gateway, context.CancelFunc) {
	t.Helper()
	g, err := gateway.Listen(local, local, token)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- g.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := result(t, done); err != nil {
			t.Error(err)
		}
	})
	return g, cancel
}

func result(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(wait):
		t.Fatal("timed out waiting for shutdown")
		return nil
	}
}

func startAgent(t *testing.T, g *gateway.Gateway, a *Agent) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- a.Start(token, g.AgentAddr()) }()
	t.Cleanup(a.Stop)
	select {
	case <-g.Ready():
	case err := <-done:
		t.Fatalf("Start returned early: %v", err)
	case <-time.After(wait):
		t.Fatal("agent did not register")
	}
	return done
}

func TestHTTPSViaGateway(t *testing.T) {
	// A response larger than the smux receive window exercises flow control.
	want := strings.Repeat("through the agent\n", 8192)
	target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, want)
	}))
	defer target.Close()
	g, shutdown := startGateway(t)
	addr := target.Listener.Addr().String()
	connect(t, g, "localhost:0", "", http.StatusBadRequest)
	connect(t, g, addr, "", http.StatusServiceUnavailable)
	if err := NewAgent().Start("wrong", g.AgentAddr()); err == nil {
		t.Fatal("invalid token accepted")
	}
	done := startAgent(t, g, NewAgent())
	if err := NewAgent().Start(token, g.AgentAddr()); err == nil {
		t.Fatal("second agent accepted")
	}

	client := target.Client()
	client.Timeout = wait
	client.Transport.(*http.Transport).Proxy = http.ProxyURL(&url.URL{Scheme: "http", Host: g.ProxyAddr()})
	resp, err := client.Get(target.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusOK || string(body) != want {
		t.Fatalf("HTTPS response: status=%d bytes=%d error=%v", resp.StatusCode, len(body), err)
	}
	target.Close()
	connect(t, g, addr, "", http.StatusBadGateway)
	shutdown()
	if err := result(t, done); err == nil {
		t.Fatal("Start should report an unexpected session loss")
	}
}

func TestLimitAndStop(t *testing.T) {
	g, _ := startGateway(t)
	a := &Agent{limit: 1}
	done := startAgent(t, g, a)
	if err := a.Start(token, g.AgentAddr()); err == nil {
		t.Fatal("duplicate Start succeeded")
	}

	listener, err := net.Listen("tcp", local)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	addr := listener.Addr().String()
	// Send payload in the same write as CONNECT, before the HTTP server hijacks.
	first := connect(t, g, addr, "ping", http.StatusOK)
	listener.(*net.TCPListener).SetDeadline(time.Now().Add(wait))
	target, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	target.SetDeadline(time.Now().Add(wait))
	expectBytes(t, target, "ping")
	connect(t, g, addr, "", http.StatusServiceUnavailable)
	if _, err := io.WriteString(target, "pong"); err != nil {
		t.Fatal(err)
	}
	expectBytes(t, first, "pong")

	stopped := make(chan error, 1)
	go func() {
		a.Stop()
		a.Stop()
		stopped <- nil
	}()
	result(t, stopped)
	if err := result(t, done); err != nil {
		t.Fatalf("Start after local Stop: %v", err)
	}
	for _, conn := range []net.Conn{first, target} {
		if n, err := conn.Read(make([]byte, 1)); n != 0 || err != io.EOF {
			t.Errorf("connection not closed: n=%d err=%v", n, err)
		}
	}
}

func connect(t *testing.T, g *gateway.Gateway, addr, data string, want int) net.Conn {
	t.Helper()
	c, err := net.DialTimeout("tcp", g.ProxyAddr(), wait)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	c.SetDeadline(time.Now().Add(wait))
	if _, err := fmt.Fprintf(c, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n%s", addr, addr, data); err != nil {
		t.Fatal(err)
	}
	res, err := http.ReadResponse(bufio.NewReader(c), &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != want {
		t.Fatalf("CONNECT: got %d, want %d", res.StatusCode, want)
	}
	if want != http.StatusOK {
		res.Body.Close()
	}
	return c
}

func expectBytes(t *testing.T, r io.Reader, want string) {
	t.Helper()
	buf := make([]byte, len(want))
	if _, err := io.ReadFull(r, buf); err != nil || string(buf) != want {
		t.Fatalf("read %q, want %q, err=%v", buf, want, err)
	}
}
