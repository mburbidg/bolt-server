package handshake

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// Magic identification bytes sent by client on connection start.
var MagicBoltIdentification = [4]byte{0x60, 0x60, 0xB0, 0x17}

var (
	ErrInvalidMagic        = errors.New("invalid bolt magic header")
	ErrNoVersionMatch      = errors.New("no compatible bolt version found")
	ErrInvalidHandshake    = errors.New("invalid bolt handshake exchange")
	ErrManifestNegotiation = errors.New("manifest negotiation error")
)

// Version represents a Bolt protocol version.
type Version struct {
	Major byte
	Minor byte
	Range byte // number of minor versions below Minor supported (0 for single version)
}

func (v Version) String() string {
	if v.Range > 0 {
		return fmt.Sprintf("Bolt %d.%d-%d", v.Major, v.Minor, int(v.Minor)-int(v.Range))
	}
	return fmt.Sprintf("Bolt %d.%d", v.Major, v.Minor)
}

func (v Version) ToUint32() uint32 {
	return uint32(v.Range)<<16 | uint32(v.Minor)<<8 | uint32(v.Major)
}

func (v Version) ToBytes() [4]byte {
	var b [4]byte
	b[0] = 0x00
	b[1] = v.Range
	b[2] = v.Minor
	b[3] = v.Major
	return b
}

func VersionFromBytes(b [4]byte) Version {
	return Version{
		Range: b[1],
		Minor: b[2],
		Major: b[3],
	}
}

func VersionFromUint32(val uint32) Version {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], val)
	return VersionFromBytes(b)
}

// Matches checks if a target (concrete) version is satisfied by v (which may have a range).
func (v Version) Matches(target Version) bool {
	if v.Major != target.Major {
		return false
	}
	if target.Range > 0 {
		// Target has range, check overlap
		targetMin := target.Minor - target.Range
		vMin := v.Minor - v.Range
		return v.Minor >= targetMin && target.Minor >= vMin
	}
	// Concrete target
	minMinor := byte(0)
	if v.Minor >= v.Range {
		minMinor = v.Minor - v.Range
	}
	return target.Minor <= v.Minor && target.Minor >= minMinor
}

// DefaultSupportedVersions returns the standard supported versions for this server (Bolt 5.8 down to 5.0).
func DefaultSupportedVersions() []Version {
	return []Version{
		{Major: 5, Minor: 8, Range: 8}, // 5.8 down to 5.0
	}
}

// ReadVarInt reads a Bolt 7-bit continuation encoded VarInt from r.
func ReadVarInt(r io.Reader) (uint64, error) {
	var val uint64
	var shift uint
	var b [1]byte
	for {
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return 0, err
		}
		val |= uint64(b[0]&0x7F) << shift
		if (b[0] & 0x80) == 0 {
			break
		}
		shift += 7
		if shift >= 64 {
			return 0, errors.New("varint overflow")
		}
	}
	return val, nil
}

// WriteVarInt writes a Bolt 7-bit continuation encoded VarInt to w.
func WriteVarInt(w io.Writer, val uint64) error {
	var buf []byte
	for {
		b := byte(val & 0x7F)
		val >>= 7
		if val > 0 {
			b |= 0x80
			buf = append(buf, b)
		} else {
			buf = append(buf, b)
			break
		}
	}
	_, err := w.Write(buf)
	return err
}

// NegotiateHandshake performs the Bolt handshake on a new client connection.
// It returns the negotiated Bolt Version and negotiated capabilities bitmask.
func NegotiateHandshake(rw io.ReadWriter, supportedVersions []Version, capabilities uint64) (Version, uint64, error) {
	// 1. Read Bolt Identification (4 bytes)
	var magic [4]byte
	if _, err := io.ReadFull(rw, magic[:]); err != nil {
		return Version{}, 0, fmt.Errorf("failed to read magic header: %w", err)
	}
	if magic != MagicBoltIdentification {
		return Version{}, 0, fmt.Errorf("%w: got %x", ErrInvalidMagic, magic)
	}

	// 2. Read 4 proposed version integers (16 bytes)
	var proposals [4][4]byte
	for i := range 4 {
		if _, err := io.ReadFull(rw, proposals[i][:]); err != nil {
			return Version{}, 0, fmt.Errorf("failed to read proposal %d: %w", i, err)
		}
	}

	if len(supportedVersions) == 0 {
		supportedVersions = DefaultSupportedVersions()
	}

	// Check if client proposed Manifest v1: 0x00 0x00 0x01 0xFF
	hasManifest := false
	for _, prop := range proposals {
		if prop == [4]byte{0x00, 0x00, 0x01, 0xFF} {
			hasManifest = true
			break
		}
	}

	if hasManifest {
		// Server responds with manifest v1 handshake response
		manifestResp := [4]byte{0x00, 0x00, 0x01, 0xFF}
		if _, err := rw.Write(manifestResp[:]); err != nil {
			return Version{}, 0, err
		}
		// Write number of supported version ranges
		if err := WriteVarInt(rw, uint64(len(supportedVersions))); err != nil {
			return Version{}, 0, err
		}
		for _, v := range supportedVersions {
			vb := v.ToBytes()
			if _, err := rw.Write(vb[:]); err != nil {
				return Version{}, 0, err
			}
		}
		// Write offered capabilities
		if err := WriteVarInt(rw, capabilities); err != nil {
			return Version{}, 0, err
		}

		// Read client's chosen version (4 bytes) and chosen capabilities
		var chosenBytes [4]byte
		if _, err := io.ReadFull(rw, chosenBytes[:]); err != nil {
			return Version{}, 0, fmt.Errorf("failed to read manifest chosen version: %w", err)
		}
		chosenVersion := VersionFromBytes(chosenBytes)

		chosenCaps, err := ReadVarInt(rw)
		if err != nil {
			return Version{}, 0, fmt.Errorf("failed to read manifest chosen caps: %w", err)
		}

		// Validate chosen version is in supported versions
		matched := false
		for _, supp := range supportedVersions {
			if supp.Matches(chosenVersion) {
				matched = true
				break
			}
		}
		if !matched {
			return Version{}, 0, fmt.Errorf("%w: client chose %s", ErrNoVersionMatch, chosenVersion)
		}

		return chosenVersion, chosenCaps & capabilities, nil
	}

	// Classic Handshake negotiation:
	// Iterate through client's proposals in order of preference
	for _, propBytes := range proposals {
		if propBytes == [4]byte{0, 0, 0, 0} {
			continue
		}
		propVer := VersionFromBytes(propBytes)
		for _, supp := range supportedVersions {
			if supp.Matches(propVer) {
				// Pick the highest mutually supported minor version
				selectedMinor := propVer.Minor
				if supp.Minor < selectedMinor {
					selectedMinor = supp.Minor
				}
				selected := Version{
					Major: supp.Major,
					Minor: selectedMinor,
					Range: 0,
				}
				resp := selected.ToBytes()
				if _, err := rw.Write(resp[:]); err != nil {
					return Version{}, 0, err
				}
				return selected, 0, nil
			}
		}
	}

	// No match found - send 0x00000000
	noMatch := [4]byte{0, 0, 0, 0}
	_, _ = rw.Write(noMatch[:])
	return Version{}, 0, ErrNoVersionMatch
}
