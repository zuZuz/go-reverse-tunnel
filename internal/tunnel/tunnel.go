// Package tunnel relays bytes between a TCP connection and a multiplexed stream.
package tunnel

import (
	"context"
	"errors"
	"io"
	"net"
	"time"
)

const IdleTimeout = 90 * time.Second

type Conn interface {
	net.Conn
	CloseWrite() error
}

type TCPConn interface {
	Conn
	SetLinger(int) error
}

// Relay owns both endpoints and returns only after both pumps have exited.
func Relay(ctx context.Context, tcp TCPConn, stream Conn, idle time.Duration) error {
	refresh := func() error {
		deadline := time.Now().Add(idle)
		return errors.Join(tcp.SetDeadline(deadline), stream.SetDeadline(deadline))
	}
	if err := refresh(); err != nil {
		tcp.Close()
		stream.Close()
		return err
	}

	done := make(chan error, 2)
	pump := func(dst, src Conn) {
		_, err := io.Copy(activityWriter{dst, refresh}, src)
		if err == nil {
			// A peer may still send a response after seeing our FIN.
			err = dst.CloseWrite()
		}
		done <- err
	}
	go pump(tcp, stream)
	go pump(stream, tcp)

	var err error
	pending := 2
	for pending > 0 && err == nil {
		select {
		case <-ctx.Done():
			err = ctx.Err()
		case err = <-done:
			pending--
		}
	}
	// Interrupt blocked reads and writes before waiting on the other direction.
	if errors.Is(err, io.ErrUnexpectedEOF) && ctx.Err() == nil {
		// The peer aborted this stream without sending a clean half-close.
		err = errors.Join(err, tcp.SetLinger(0))
	}
	tcp.Close()
	stream.Close()
	for range pending {
		<-done
	}
	return err
}

type activityWriter struct {
	dst     io.Writer
	refresh func() error
}

func (w activityWriter) Write(p []byte) (int, error) {
	n, err := w.dst.Write(p)
	if n > 0 && err == nil {
		// Traffic in either direction keeps the entire tunnel alive.
		err = w.refresh()
	}
	return n, err
}
