package gateway

import (
	"bufio"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"time"

	"reverseproxy/internal/protocol"
	"reverseproxy/internal/tunnel"
)

func (g *Gateway) connect(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodConnect {
		w.Header().Set("Allow", http.MethodConnect)
		reject(w, http.StatusMethodNotAllowed, "CONNECT required")
		return
	}
	if r.ContentLength != 0 || len(r.TransferEncoding) > 0 {
		reject(w, http.StatusBadRequest, "CONNECT body not allowed")
		return
	}
	addr := r.RequestURI
	if !protocol.ValidTarget(addr) {
		reject(w, http.StatusBadRequest, "invalid target")
		return
	}
	mux := g.acquire()
	if mux == nil {
		reject(w, http.StatusServiceUnavailable, "no active agent")
		return
	}
	defer g.wg.Done()
	stream, err := mux.OpenStream()
	if err != nil {
		slog.Debug("open stream", "target", addr, "err", err)
		reject(w, http.StatusServiceUnavailable, "agent unavailable")
		return
	}
	if code := requestTarget(stream, addr); code != http.StatusOK {
		reject(w, code, http.StatusText(code))
		stream.Close()
		return
	}

	conn, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		reject(w, http.StatusInternalServerError, "cannot establish tunnel")
		stream.Close()
		return
	}
	client, ok := conn.(tunnel.TCPConn)
	if !ok {
		conn.Close()
		stream.Close()
		return
	}
	// After Hijack, Server.Close can no longer interrupt the response write.
	ctx := mux.Context()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	if err = client.SetWriteDeadline(time.Now().Add(protocol.WriteTimeout)); err == nil {
		_, err = rw.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n")
	}
	if err == nil {
		err = rw.Flush()
	}
	stop()
	if err != nil {
		slog.Debug("write CONNECT response", "target", addr, "err", err)
		client.Close()
		stream.Close()
		return
	}
	// Hijack may have already buffered part of the client's first TLS record.
	if rw.Reader.Buffered() > 0 {
		client = &bufferedClient{TCPConn: client, reader: rw.Reader}
	}
	if err := tunnel.Relay(ctx, client, stream.Framed(), tunnel.IdleTimeout); err != nil && ctx.Err() == nil {
		slog.Debug("client tunnel closed", "target", addr, "err", err)
	}
}

// Flush the rejection before closing the stream, which may block on the agent.
func reject(w http.ResponseWriter, code int, message string) {
	body := message + "\n"
	h := w.Header()
	h.Set("Connection", "close")
	h.Set("Content-Type", "text/plain; charset=utf-8")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Content-Length", strconv.Itoa(len(body)))
	rc := http.NewResponseController(w)
	if err := rc.SetWriteDeadline(time.Now().Add(protocol.WriteTimeout)); err != nil {
		slog.Debug("set response deadline", "err", err)
	}
	w.WriteHeader(code)
	_, err := io.WriteString(w, body)
	if err == nil {
		err = rc.Flush()
	}
	if err != nil {
		slog.Debug("write proxy error", "status", code, "err", err)
	}
}

func requestTarget(stream net.Conn, addr string) int {
	if err := stream.SetWriteDeadline(time.Now().Add(protocol.HeaderTimeout)); err != nil {
		return http.StatusBadGateway
	}
	if err := protocol.WriteMessage(stream, addr); err != nil {
		return http.StatusBadGateway
	}
	if err := stream.SetReadDeadline(time.Now().Add(protocol.StatusTimeout)); err != nil {
		return http.StatusBadGateway
	}
	status, err := protocol.ReadStatus(stream)
	if err != nil {
		return http.StatusBadGateway
	}
	switch status {
	case protocol.OK:
		return http.StatusOK
	case protocol.Busy:
		return http.StatusServiceUnavailable
	default:
		return http.StatusBadGateway
	}
}

type bufferedClient struct {
	tunnel.TCPConn
	reader *bufio.Reader
}

func (c *bufferedClient) Read(p []byte) (int, error) { return c.reader.Read(p) }
