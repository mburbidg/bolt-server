package handshake_test

import (
	"bytes"
	"testing"

	"github.com/mburbidg/bolt-server/handshake"
)

type memoryRW struct {
	readBuf  *bytes.Buffer
	writeBuf *bytes.Buffer
}

func (m *memoryRW) Read(p []byte) (int, error) {
	return m.readBuf.Read(p)
}

func (m *memoryRW) Write(p []byte) (int, error) {
	return m.writeBuf.Write(p)
}

func TestHandshakeClassicNegotiation(t *testing.T) {
	var clientInput bytes.Buffer
	// Magic
	clientInput.Write(handshake.MagicBoltIdentification[:])
	// 4 proposals: Bolt 5.4, Bolt 4.4, 0, 0
	prop1 := handshake.Version{Major: 5, Minor: 4, Range: 0}.ToBytes()
	prop2 := handshake.Version{Major: 4, Minor: 4, Range: 0}.ToBytes()
	var propEmpty [4]byte

	clientInput.Write(prop1[:])
	clientInput.Write(prop2[:])
	clientInput.Write(propEmpty[:])
	clientInput.Write(propEmpty[:])

	var serverOutput bytes.Buffer
	rw := &memoryRW{readBuf: &clientInput, writeBuf: &serverOutput}

	supported := []handshake.Version{
		{Major: 5, Minor: 4, Range: 4},
	}

	selected, caps, err := handshake.NegotiateHandshake(rw, supported, 0)
	if err != nil {
		t.Fatalf("NegotiateHandshake failed: %v", err)
	}

	if selected.Major != 5 || selected.Minor != 4 {
		t.Fatalf("expected Bolt 5.4, got %s", selected)
	}
	if caps != 0 {
		t.Fatalf("expected caps 0, got %d", caps)
	}

	resp := serverOutput.Bytes()
	if len(resp) != 4 {
		t.Fatalf("expected 4 bytes response, got %d", len(resp))
	}
	respVer := handshake.VersionFromBytes([4]byte(resp))
	if respVer.Major != 5 || respVer.Minor != 4 {
		t.Errorf("server sent unexpected response version %s", respVer)
	}
}

func TestHandshakeManifestNegotiation(t *testing.T) {
	var clientToServer bytes.Buffer
	var serverToClient bytes.Buffer

	// 1. Client sends magic + proposals including Manifest v1
	clientToServer.Write(handshake.MagicBoltIdentification[:])
	manifestProp := [4]byte{0x00, 0x00, 0x01, 0xFF}
	var empty [4]byte
	clientToServer.Write(manifestProp[:])
	clientToServer.Write(empty[:])
	clientToServer.Write(empty[:])
	clientToServer.Write(empty[:])

	// For manifest roundtrip, client will also send chosen version (5.4) and caps (0x01)
	chosenVer := handshake.Version{Major: 5, Minor: 4, Range: 0}.ToBytes()
	clientToServer.Write(chosenVer[:])
	if err := handshake.WriteVarInt(&clientToServer, 0x01); err != nil {
		t.Fatal(err)
	}

	rw := &memoryRW{readBuf: &clientToServer, writeBuf: &serverToClient}
	supported := []handshake.Version{
		{Major: 5, Minor: 8, Range: 8},
	}

	selected, caps, err := handshake.NegotiateHandshake(rw, supported, 0x03)
	if err != nil {
		t.Fatalf("manifest negotiation failed: %v", err)
	}

	if selected.Major != 5 || selected.Minor != 4 {
		t.Fatalf("expected Bolt 5.4, got %s", selected)
	}
	if caps != 0x01 {
		t.Fatalf("expected caps 0x01, got 0x%x", caps)
	}
}
