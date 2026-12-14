// Package gateway serves HTTP CONNECT over a single authenticated agent session.
package gateway

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"

	"reverseproxy/internal/protocol"
	"reverseproxy/internal/tunnel"
)

type Gateway struct {
	proxy  net.Listener
	agents net.Listener
	token  string

	mu       sync.Mutex
	current  *session
	ready    chan struct{}
	stopping bool
	wg       sync.WaitGroup
}

// Listen binds both ports. Serve owns the listeners and closes them on exit.
func Listen(proxyAddr, agentAddr, token string) (*Gateway, error) {
	if len(token) == 0 || len(token) > protocol.MaxSize {
		return nil, errors.New("invalid token length")
	}
	proxy, err := net.Listen("tcp", proxyAddr)
	if err != nil {
		return nil, fmt.Errorf("listen for clients: %w", err)
	}
	agents, err := net.Listen("tcp", agentAddr)
	if err != nil {
		proxy.Close()
		return nil, fmt.Errorf("listen for agents: %w", err)
	}
	return &Gateway{
		proxy: proxy, agents: agents, token: token, ready: make(chan struct{}),
	}, nil
}

func (g *Gateway) ProxyAddr() string { return g.proxy.Addr().String() }
func (g *Gateway) AgentAddr() string { return g.agents.Addr().String() }

// Ready is closed when an authenticated session is available.
func (g *Gateway) Ready() <-chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.ready
}

func (g *Gateway) Serve(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	server := &http.Server{
		Handler:           http.HandlerFunc(g.connect),
		ReadHeaderTimeout: protocol.HeaderTimeout,
		ReadTimeout:       protocol.HeaderTimeout,
		IdleTimeout:       tunnel.IdleTimeout,
	}
	results := make(chan error, 2)
	go func() {
		results <- server.Serve(g.proxy)
		cancel()
	}()
	go func() {
		results <- g.acceptAgents(ctx)
		cancel()
	}()
	<-ctx.Done()

	// No CONNECT may register with wg after this point. Cancellation also
	// interrupts pending authentication and the relays of hijacked clients.
	g.mu.Lock()
	g.stopping = true
	g.mu.Unlock()
	var err error
	record := func(e error) {
		if e != nil && !errors.Is(e, http.ErrServerClosed) && !errors.Is(e, net.ErrClosed) {
			err = errors.Join(err, e)
		}
	}
	record(g.agents.Close())
	// Interrupt incomplete HTTP requests. Hijacked tunnels use the session context.
	record(server.Close())
	for range 2 {
		record(<-results)
	}
	// Both accept loops have exited, so no more handlers can register.
	g.wg.Wait()
	return err
}
