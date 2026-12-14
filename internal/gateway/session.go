package gateway

import (
	"context"
	"crypto/subtle"
	"errors"
	"log/slog"
	"net"
	"time"

	"github.com/xtaci/smux"

	"reverseproxy/internal/protocol"
)

// A reserved session becomes available to CONNECT once mux is set.
type session struct{ mux *protocol.Mux }

func (g *Gateway) acceptAgents(ctx context.Context) error {
	var delay time.Duration
	for {
		conn, err := g.agents.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			var ne net.Error
			if !errors.As(err, &ne) || !ne.Temporary() {
				return err
			}
			// Match net/http's accept backoff, but interrupt it on shutdown.
			if delay == 0 {
				delay = 5 * time.Millisecond
			} else {
				delay = min(2*delay, time.Second)
			}
			slog.Warn("accept agent", "err", err, "retry_in", delay)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(delay):
				continue
			}
		}
		delay = 0
		g.wg.Add(1)
		go func() {
			defer g.wg.Done()
			g.serveAgent(ctx, conn)
		}()
	}
}

func (g *Gateway) serveAgent(ctx context.Context, conn net.Conn) {
	defer conn.Close()
	stopAuth := context.AfterFunc(ctx, func() { conn.Close() })
	defer stopAuth()
	if err := conn.SetDeadline(time.Now().Add(protocol.AuthTimeout)); err != nil {
		return
	}
	token, err := protocol.ReadMessage(conn)
	if err != nil || subtle.ConstantTimeCompare([]byte(token), []byte(g.token)) != 1 {
		protocol.WriteStatus(conn, protocol.Unauthorized)
		return
	}

	// Reserve the slot before replying. CONNECT sees it only after mux is set.
	s := &session{}
	g.mu.Lock()
	if g.current != nil || g.stopping {
		g.mu.Unlock()
		protocol.WriteStatus(conn, protocol.Busy)
		return
	}
	g.current = s
	g.mu.Unlock()
	defer func() {
		g.mu.Lock()
		g.current = nil
		if s.mux != nil {
			g.ready = make(chan struct{})
		}
		g.mu.Unlock()
	}()

	if err := protocol.WriteStatus(conn, protocol.OK); err != nil {
		return
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		return
	}
	mux, err := protocol.NewMux(ctx, conn, smux.Server)
	if err != nil {
		slog.Error("start smux", "err", err)
		return
	}
	stopAuth()
	defer mux.Close()

	g.mu.Lock()
	if g.stopping || mux.Context().Err() != nil {
		g.mu.Unlock()
		return
	}
	s.mux = mux
	close(g.ready)
	g.mu.Unlock()
	slog.Info("agent connected", "remote", conn.RemoteAddr())

	// Only the gateway opens streams. Accept detects peer EOF even on an
	// otherwise idle session. An agent-initiated stream violates the protocol.
	_, err = mux.AcceptStream()
	if err == nil {
		slog.Warn("unexpected stream from agent")
	} else if ctx.Err() == nil {
		slog.Debug("agent session ended", "err", err)
	}
	slog.Info("agent disconnected", "remote", conn.RemoteAddr())
}

func (g *Gateway) acquire() *protocol.Mux {
	g.mu.Lock()
	defer g.mu.Unlock()
	s := g.current
	if g.stopping || s == nil || s.mux == nil || s.mux.Context().Err() != nil {
		return nil
	}
	g.wg.Add(1)
	return s.mux
}
