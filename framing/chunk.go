package framing

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const (
	// MaxChunkSize is the maximum size in bytes of a single chunk payload (uint16 max is 65535).
	MaxChunkSize = 65535

	// DefaultChunkSize is the default buffer size before chunking.
	DefaultChunkSize = 8192
)

var (
	ErrChunkTooLarge = errors.New("chunk size exceeds maximum allowed")
	ErrUnexpectedEOF = io.ErrUnexpectedEOF
)

// ChunkReader reads messages that are framed into chunks terminated with a 0x0000 marker.
type ChunkReader struct {
	r             io.Reader
	currentChunk  []byte
	chunkOffset   int
	messageClosed bool
}

// NewChunkReader returns a new ChunkReader for the given underlying reader.
func NewChunkReader(r io.Reader) *ChunkReader {
	return &ChunkReader{r: r, messageClosed: true}
}

// NextMessage prepares the reader to read the next chunked message from the stream.
// It returns true if a message is available, or false on EOF.
func (cr *ChunkReader) NextMessage() bool {
	cr.messageClosed = false
	cr.currentChunk = nil
	cr.chunkOffset = 0
	return true
}

// Read implements io.Reader to read bytes from the current message.
// When the zero-chunk (0x0000) end of message marker is reached, Read returns io.EOF.
func (cr *ChunkReader) Read(p []byte) (int, error) {
	if cr.messageClosed {
		return 0, io.EOF
	}

	for cr.chunkOffset >= len(cr.currentChunk) {
		// Read next chunk header
		var header [2]byte
		if _, err := io.ReadFull(cr.r, header[:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				cr.messageClosed = true
			}
			return 0, err
		}

		chunkSize := int(binary.BigEndian.Uint16(header[:]))
		if chunkSize == 0 {
			// Zero chunk signifies End Of Message (EOM)
			cr.messageClosed = true
			return 0, io.EOF
		}

		chunkBuf := make([]byte, chunkSize)
		if _, err := io.ReadFull(cr.r, chunkBuf); err != nil {
			cr.messageClosed = true
			return 0, err
		}

		cr.currentChunk = chunkBuf
		cr.chunkOffset = 0
	}

	n := copy(p, cr.currentChunk[cr.chunkOffset:])
	cr.chunkOffset += n
	return n, nil
}

// ReadFullMessage reads the entire current message payload until the 0x0000 end-of-message marker.
func (cr *ChunkReader) ReadFullMessage() ([]byte, error) {
	cr.messageClosed = false
	cr.currentChunk = nil
	cr.chunkOffset = 0

	var buf bytes.Buffer
	var chunkHeader [2]byte

	for {
		if _, err := io.ReadFull(cr.r, chunkHeader[:]); err != nil {
			return nil, err
		}

		chunkSize := int(binary.BigEndian.Uint16(chunkHeader[:]))
		if chunkSize == 0 {
			// End of message
			cr.messageClosed = true
			return buf.Bytes(), nil
		}

		if _, err := io.CopyN(&buf, cr.r, int64(chunkSize)); err != nil {
			return nil, err
		}
	}
}

// ChunkWriter writes messages into chunks terminated with a 0x0000 marker.
type ChunkWriter struct {
	w         io.Writer
	buf       bytes.Buffer
	chunkSize int
}

// NewChunkWriter returns a new ChunkWriter.
func NewChunkWriter(w io.Writer) *ChunkWriter {
	return NewChunkWriterSize(w, MaxChunkSize)
}

// NewChunkWriterSize returns a new ChunkWriter with a specific max chunk size.
func NewChunkWriterSize(w io.Writer, chunkSize int) *ChunkWriter {
	if chunkSize <= 0 || chunkSize > MaxChunkSize {
		chunkSize = MaxChunkSize
	}
	return &ChunkWriter{
		w:         w,
		chunkSize: chunkSize,
	}
}

// Write writes data to the internal message buffer.
func (cw *ChunkWriter) Write(p []byte) (int, error) {
	return cw.buf.Write(p)
}

// FlushMessage flushes all buffered data as chunk(s) and writes the zero-chunk (0x0000) end marker.
func (cw *ChunkWriter) FlushMessage() error {
	data := cw.buf.Bytes()
	for len(data) > 0 {
		n := min(len(data), cw.chunkSize)
		chunk := data[:n]
		data = data[n:]

		var header [2]byte
		binary.BigEndian.PutUint16(header[:], uint16(n))
		if _, err := cw.w.Write(header[:]); err != nil {
			return fmt.Errorf("failed to write chunk header: %w", err)
		}
		if _, err := cw.w.Write(chunk); err != nil {
			return fmt.Errorf("failed to write chunk body: %w", err)
		}
	}

	// Write zero chunk (EOM)
	if _, err := cw.w.Write([]byte{0x00, 0x00}); err != nil {
		return fmt.Errorf("failed to write end-of-message marker: %w", err)
	}

	cw.buf.Reset()
	return nil
}
