package framing_test

import (
	"bytes"
	"io"
	"testing"

	"github.com/mburbidg/bolt-server/framing"
)

func TestChunkFraming(t *testing.T) {
	var buf bytes.Buffer
	writer := framing.NewChunkWriterSize(&buf, 10)

	msg1 := []byte("Hello world from Bolt framing!")
	if _, err := writer.Write(msg1); err != nil {
		t.Fatal(err)
	}
	if err := writer.FlushMessage(); err != nil {
		t.Fatal(err)
	}

	msg2 := []byte("Second message")
	if _, err := writer.Write(msg2); err != nil {
		t.Fatal(err)
	}
	if err := writer.FlushMessage(); err != nil {
		t.Fatal(err)
	}

	reader := framing.NewChunkReader(&buf)

	got1, err := reader.ReadFullMessage()
	if err != nil {
		t.Fatalf("read msg1 failed: %v", err)
	}
	if string(got1) != string(msg1) {
		t.Errorf("msg1 mismatch: got %q, want %q", string(got1), string(msg1))
	}

	got2, err := reader.ReadFullMessage()
	if err != nil {
		t.Fatalf("read msg2 failed: %v", err)
	}
	if string(got2) != string(msg2) {
		t.Errorf("msg2 mismatch: got %q, want %q", string(got2), string(msg2))
	}

	// Next read on finished buffer should return EOF
	_, err = reader.ReadFullMessage()
	if err != io.EOF && err != io.ErrUnexpectedEOF {
		t.Logf("got err on empty: %v", err)
	}
}
