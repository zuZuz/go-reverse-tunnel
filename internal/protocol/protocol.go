// Package protocol defines the handshake and transport shared by the gateway and agent.
package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"
	"unicode"
)

const (
	MaxSize       = 1024
	AuthTimeout   = 5 * time.Second
	HeaderTimeout = 5 * time.Second
	DialTimeout   = 10 * time.Second
	StatusTimeout = 15 * time.Second
	WriteTimeout  = 3 * time.Second
)

type Status byte

const (
	OK            Status = 0x00
	Unauthorized  Status = 0x01
	Busy          Status = 0x02
	DialFailed    Status = 0x03
	InvalidTarget Status = 0x04
)

func WriteMessage(w io.Writer, msg string) error {
	if len(msg) == 0 || len(msg) > MaxSize {
		return errors.New("invalid message length")
	}
	frame := make([]byte, 2+len(msg))
	binary.BigEndian.PutUint16(frame, uint16(len(msg)))
	copy(frame[2:], msg)
	n, err := w.Write(frame)
	if err == nil && n != len(frame) {
		return io.ErrShortWrite
	}
	return err
}

// ReadMessage consumes exactly one frame. Subsequent bytes may belong to smux.
func ReadMessage(r io.Reader) (string, error) {
	var header [2]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return "", err
	}
	size := binary.BigEndian.Uint16(header[:])
	if size == 0 || size > MaxSize {
		return "", errors.New("invalid message length")
	}
	body := make([]byte, size)
	if _, err := io.ReadFull(r, body); err != nil {
		return "", err
	}
	return string(body), nil
}

func WriteStatus(conn net.Conn, status Status) error {
	if err := conn.SetWriteDeadline(time.Now().Add(WriteTimeout)); err != nil {
		return err
	}
	n, err := conn.Write([]byte{byte(status)})
	if err == nil && n != 1 {
		return io.ErrShortWrite
	}
	return err
}

func ReadStatus(r io.Reader) (Status, error) {
	var b [1]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return 0, err
	}
	if Status(b[0]) > InvalidTarget {
		return 0, fmt.Errorf("unknown status %d", b[0])
	}
	return Status(b[0]), nil
}

// ValidTarget checks CONNECT authority syntax without resolving on the gateway.
func ValidTarget(addr string) bool {
	if len(addr) > MaxSize || strings.ContainsAny(addr, "/\\@?#") ||
		strings.ContainsFunc(addr, unicode.IsSpace) || strings.ContainsFunc(addr, unicode.IsControl) {
		return false
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		return false
	}
	n, err := strconv.ParseUint(port, 10, 16)
	return err == nil && n > 0
}
