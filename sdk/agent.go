// Package sdk implements the mobile entry point for the reverse TCP proxy.
package sdk

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/xtaci/smux"

	"reverseproxy/internal/protocol"
)

const defaultLimit = 32

// Agent serves one gateway session at a time. Its zero value is usable.
type Agent struct {
	mu      sync.Mutex
	current *run
	limit   int
}

type run struct {
	cancel context.CancelFunc
	done   chan struct{}
}

func NewAgent() *Agent {
	return &Agent{}
}

// Start blocks until Stop or a session failure. Call it off the Android UI thread.
// A restart can be rejected while the gateway releases the previous session.
// The agent never reconnects automatically.
func (a *Agent) Start(token, endpoint string) error {
	if len(token) == 0 || len(token) > protocol.MaxSize {
		return errors.New("invalid token length")
	}
	if !protocol.ValidTarget(endpoint) {
		return errors.New("invalid gateway address")
	}

	a.mu.Lock()
	if a.current != nil {
		a.mu.Unlock()
		return errors.New("agent already running")
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &run{cancel: cancel, done: make(chan struct{})}
	a.current = r
	a.mu.Unlock()

	err := a.serve(ctx, token, endpoint)

	a.mu.Lock()
	if ctx.Err() != nil {
		err = nil // Local Stop, including during dial or authentication.
	}
	cancel()
	a.current = nil
	close(r.done)
	a.mu.Unlock()
	return err
}

// Stop interrupts in-flight network operations and waits for all handlers.
// Concurrent calls are safe. On an idle Agent it does nothing, even if a
// goroutine has been scheduled to call Start but has not registered its run.
func (a *Agent) Stop() {
	a.mu.Lock()
	r := a.current
	a.mu.Unlock()
	if r != nil {
		r.cancel()
		<-r.done
	}
}

func (a *Agent) serve(ctx context.Context, token, endpoint string) error {
	dialer := net.Dialer{Timeout: protocol.DialTimeout}
	conn, err := dialer.DialContext(ctx, "tcp", endpoint)
	if err != nil {
		return fmt.Errorf("dial gateway: %w", err)
	}
	defer conn.Close()
	stopAuth := context.AfterFunc(ctx, func() { conn.Close() })
	err = authenticate(conn, token)
	stopAuth()
	if err != nil {
		return fmt.Errorf("authenticate: %w", err)
	}

	session, err := protocol.NewMux(ctx, conn, smux.Client)
	if err != nil {
		return fmt.Errorf("start smux: %w", err)
	}
	var wg sync.WaitGroup
	defer func() {
		// A remote disconnect must also cancel target dials and live tunnels.
		session.Close()
		wg.Wait()
	}()

	limit := a.limit
	if limit == 0 {
		limit = defaultLimit
	}
	slots := make(chan struct{}, limit)
	for {
		stream, err := session.AcceptStream()
		if err != nil {
			return fmt.Errorf("accept stream: %w", err)
		}
		select {
		case slots <- struct{}{}:
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-slots }()
				handleStream(session.Context(), stream)
			}()
		default:
			// Reject before spawning a handler, even for an incomplete header.
			if err := protocol.WriteStatus(stream, protocol.Busy); err != nil {
				return fmt.Errorf("reject busy stream: %w", err)
			}
			stream.Close()
		}
	}
}

func authenticate(conn net.Conn, token string) error {
	if err := conn.SetDeadline(time.Now().Add(protocol.AuthTimeout)); err != nil {
		return err
	}
	if err := protocol.WriteMessage(conn, token); err != nil {
		return err
	}
	status, err := protocol.ReadStatus(conn)
	if err != nil {
		return err
	}
	switch status {
	case protocol.OK:
		return conn.SetDeadline(time.Time{})
	case protocol.Unauthorized:
		return errors.New("invalid token")
	case protocol.Busy:
		return errors.New("gateway already has an agent")
	default:
		return fmt.Errorf("unexpected status %d", status)
	}
}
