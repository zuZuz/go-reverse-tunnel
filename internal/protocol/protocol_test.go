package protocol

import (
	"bytes"
	"strings"
	"testing"
	"testing/iotest"
)

func TestMessageBoundaries(t *testing.T) {
	var wire bytes.Buffer
	for _, s := range []string{"a", strings.Repeat("x", MaxSize)} {
		if err := WriteMessage(&wire, s); err != nil {
			t.Fatal(err)
		}
		wire.WriteByte(byte(Busy))
		wire.WriteString("payload")
		r := iotest.OneByteReader(&wire)
		if got, err := ReadMessage(r); err != nil || got != s {
			t.Fatalf("read %q, err=%v", got, err)
		}
		if status, err := ReadStatus(r); err != nil || status != Busy {
			t.Fatalf("status=%v err=%v", status, err)
		}
		if wire.String() != "payload" {
			t.Fatalf("remaining bytes: %q", wire.String())
		}
		wire.Reset()
	}
}

func TestInvalidFrames(t *testing.T) {
	for _, raw := range []string{"", "\x00", "\x00\x00", "\x00\x02a", "\x04\x01"} {
		if _, err := ReadMessage(strings.NewReader(raw)); err == nil {
			t.Errorf("accepted malformed frame %x", raw)
		}
	}
	for _, msg := range []string{"", strings.Repeat("x", MaxSize+1)} {
		if err := WriteMessage(new(bytes.Buffer), msg); err == nil {
			t.Errorf("accepted message of length %d", len(msg))
		}
	}
	if _, err := ReadStatus(strings.NewReader("\xff")); err == nil {
		t.Error("accepted unknown status")
	}
}

func TestTargets(t *testing.T) {
	for _, addr := range []string{"example.com:443", "127.0.0.1:1", "[::1]:65535"} {
		if !ValidTarget(addr) {
			t.Errorf("rejected %q", addr)
		}
	}
	for _, addr := range []string{"", ":80", "host", "host:", "host:0", "host:65536", "host:http", "host/abc:80", "x@y:1", "x\r\n:80", "::1:443"} {
		if ValidTarget(addr) {
			t.Errorf("accepted %q", addr)
		}
	}
}
