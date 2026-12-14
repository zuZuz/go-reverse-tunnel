package protocol

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/xtaci/smux"
)

const (
	MuxWriteTimeout = 3 * time.Second
	MuxCloseTimeout = 3 * time.Second
)

// Mux owns an authenticated connection and the lifetime of all its streams.
type Mux struct {
	ctx          context.Context
	cancel       context.CancelCauseFunc
	session      *smux.Session
	closeSession func()
	stopClose    func() bool
}

// NewMux starts smux.Client or smux.Server with the same transport limits.
func NewMux(parent context.Context, conn net.Conn,
	start func(io.ReadWriteCloser, *smux.Config) (*smux.Session, error),
) (*Mux, error) {
	ctx, cancel := context.WithCancelCause(parent)
	cfg := smux.DefaultConfig()
	cfg.Version = 2 // Per-stream flow control.
	session, err := start(&muxConn{Conn: conn, cancel: cancel}, cfg)
	if err != nil {
		cancel(err)
		return nil, err
	}
	// A second smux.Close returns immediately. Join the first call on exit.
	closeSession := sync.OnceFunc(func() { session.Close() })
	return &Mux{
		ctx: ctx, cancel: cancel, session: session,
		closeSession: closeSession,
		stopClose:    context.AfterFunc(ctx, closeSession),
	}, nil
}

func (m *Mux) Context() context.Context { return m.ctx }

func (m *Mux) Close() {
	m.stopClose()
	m.cancel(nil)
	m.closeSession()
}

func (m *Mux) OpenStream() (*Stream, error)   { return m.wrap(m.session.OpenStream()) }
func (m *Mux) AcceptStream() (*Stream, error) { return m.wrap(m.session.AcceptStream()) }

func (m *Mux) wrap(stream *smux.Stream, err error) (*Stream, error) {
	if cause := context.Cause(m.ctx); cause != nil {
		return nil, cause
	}
	if err != nil {
		return nil, err
	}
	return &Stream{streamConn: stream, mux: m}, nil
}

type muxConn struct {
	net.Conn
	cancel context.CancelCauseFunc
}

func (c *muxConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if err == io.EOF {
		// smux passes transport errors through to stream readers. Reserve
		// a bare EOF for an individual stream's FIN, even during shutdown.
		err = fmt.Errorf("smux transport closed: %w", err)
	}
	return n, err
}

func (c *muxConn) Write(p []byte) (int, error) {
	// Only the smux send loop writes to this connection.
	var n int
	err := c.SetWriteDeadline(time.Now().Add(MuxWriteTimeout))
	if err == nil {
		n, err = c.Conn.Write(p)
		if err == nil && n != len(p) {
			err = io.ErrShortWrite
		}
	}
	if err != nil {
		// Session.Close waits for this send loop, so it must run elsewhere.
		c.cancel(fmt.Errorf("write smux transport: %w", err))
		c.Conn.Close()
	}
	return n, err
}

// Hide smux.WriteTo so io.Copy cannot bypass the payload decoder.
type streamConn interface {
	net.Conn
	CloseWrite() error
}

// Stream bounds the time spent waiting for a FIN, including time queued
// behind other streams. smux ignores stream write deadlines for FIN.
type Stream struct {
	streamConn
	mux *Mux
}

func (s *Stream) Close() error {
	if s.mux.ctx.Err() != nil {
		// A bare stream FIN would signal a reset to a still-running peer.
		s.mux.closeSession()
		return nil
	}
	return s.closeWithTimeout(s.streamConn.Close)
}

func (s *Stream) CloseWrite() error { return s.closeWithTimeout(s.streamConn.CloseWrite) }

func (s *Stream) closeWithTimeout(closeStream func() error) error {
	timer := time.AfterFunc(MuxCloseTimeout, func() {
		s.mux.cancel(fmt.Errorf("send smux FIN: %w", context.DeadlineExceeded))
	})
	err := closeStream()
	if !timer.Stop() {
		// The timer fired concurrently. Observe cancellation before returning.
		<-s.mux.ctx.Done()
		return context.Cause(s.mux.ctx)
	}
	return err
}
