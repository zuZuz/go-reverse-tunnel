package sdk

import (
	"context"
	"log/slog"
	"net"
	"time"

	"reverseproxy/internal/protocol"
	"reverseproxy/internal/tunnel"
)

func handleStream(ctx context.Context, stream *protocol.Stream) {
	stream.SetReadDeadline(time.Now().Add(protocol.HeaderTimeout))
	addr, err := protocol.ReadMessage(stream)
	if err != nil || !protocol.ValidTarget(addr) {
		protocol.WriteStatus(stream, protocol.InvalidTarget)
		stream.Close()
		return
	}

	dialer := net.Dialer{Timeout: protocol.DialTimeout}
	target, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		if ctx.Err() == nil {
			slog.Warn("dial target", "target", addr, "err", err)
			protocol.WriteStatus(stream, protocol.DialFailed)
		}
		stream.Close()
		return
	}
	if err := protocol.WriteStatus(stream, protocol.OK); err != nil {
		target.Close()
		stream.Close()
		return
	}
	// DialContext with network "tcp" always returns a TCP connection.
	if err := tunnel.Relay(ctx, target.(*net.TCPConn), stream.Framed(), tunnel.IdleTimeout); err != nil && ctx.Err() == nil {
		slog.Debug("target tunnel closed", "target", addr, "err", err)
	}
}
