package protocol

import (
	"encoding/binary"
	"io"
	"math"
	"sync"
)

// FramedStream carries tunnel data after the target status is OK. A zero
// length marks a clean half-close. A stream FIN without it signals a reset.
type FramedStream struct {
	*Stream
	readMu    sync.Mutex
	remaining int
	eof       bool
	writeMu   sync.Mutex
	frame     []byte
}

func (s *Stream) Framed() *FramedStream { return &FramedStream{Stream: s} }

// Only the explicit zero-length frame produces a clean EOF, even if the
// underlying stream ends exactly at a frame boundary.
func (s *FramedStream) readFull(p []byte) (int, error) {
	n, err := io.ReadFull(s.Stream, p)
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}

func (s *FramedStream) Read(p []byte) (int, error) {
	s.readMu.Lock()
	defer s.readMu.Unlock()
	if s.eof {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	if s.remaining == 0 {
		var header [2]byte
		if _, err := s.readFull(header[:]); err != nil {
			return 0, err
		}
		s.remaining = int(binary.BigEndian.Uint16(header[:]))
		if s.remaining == 0 {
			s.eof = true
			return 0, io.EOF
		}
	}
	// smux may split a payload at its frame or flow-control boundary.
	// Coalesce those fragments before handing the data to the TCP writer.
	n, err := s.readFull(p[:min(len(p), s.remaining)])
	s.remaining -= n
	return n, err
}

func (s *FramedStream) Write(p []byte) (int, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	written := 0
	for len(p) > 0 {
		size := min(len(p), math.MaxUint16)
		s.frame = binary.BigEndian.AppendUint16(s.frame[:0], uint16(size))
		s.frame = append(s.frame, p[:size]...)
		n, err := s.Stream.Write(s.frame)
		written += max(n-2, 0)
		if err != nil {
			return written, err
		}
		if n != len(s.frame) {
			return written, io.ErrShortWrite
		}
		p = p[size:]
	}
	return written, nil
}

func (s *FramedStream) CloseWrite() error {
	// The marker and smux FIN share one timeout, even with a full send window.
	return s.closeWithTimeout(func() error {
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		if _, err := s.Stream.Write([]byte{0, 0}); err != nil {
			return err
		}
		return s.streamConn.CloseWrite()
	})
}
