package packstream

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
)

// PackStream Markers
const (
	// TinyInt: 0x00 - 0x7F (positive 0..127)
	// TinyInt: 0xF0 - 0xFF (negative -16..-1)

	// Null
	MarkerNull = 0xC0

	// Float
	MarkerFloat64 = 0xC1

	// Boolean
	MarkerFalse = 0xC2
	MarkerTrue  = 0xC3

	// Integers
	MarkerInt8  = 0xC8
	MarkerInt16 = 0xC9
	MarkerInt32 = 0xCA
	MarkerInt64 = 0xCB

	// Bytes
	MarkerBytes8  = 0xCC
	MarkerBytes16 = 0xCD
	MarkerBytes32 = 0xCE

	// Strings
	MarkerTinyString = 0x80 // 0x80 .. 0x8F
	MarkerString8    = 0xD0
	MarkerString16   = 0xD1
	MarkerString32   = 0xD2

	// Lists
	MarkerTinyList = 0x90 // 0x90 .. 0x9F
	MarkerList8    = 0xD4
	MarkerList16   = 0xD5
	MarkerList32   = 0xD6

	// Maps
	MarkerTinyMap = 0xA0 // 0xA0 .. 0xAF
	MarkerMap8    = 0xD8
	MarkerMap16   = 0xD9
	MarkerMap32   = 0xDA

	// Structures
	MarkerTinyStruct = 0xB0 // 0xB0 .. 0xBF
	MarkerStruct8    = 0xDC
	MarkerStruct16   = 0xDD
)

// Structure represents a PackStream structure with a tag and fields.
type Structure struct {
	Tag    byte
	Fields []any
}

// Encoder encodes values to PackStream format.
type Encoder struct {
	w io.Writer
}

// NewEncoder creates a new PackStream encoder.
func NewEncoder(w io.Writer) *Encoder {
	return &Encoder{w: w}
}

// Encode encodes a value into PackStream format.
func (e *Encoder) Encode(v any) error {
	if v == nil {
		return e.writeBytes([]byte{MarkerNull})
	}

	switch val := v.(type) {
	case bool:
		if val {
			return e.writeBytes([]byte{MarkerTrue})
		}
		return e.writeBytes([]byte{MarkerFalse})

	case int:
		return e.encodeInt64(int64(val))
	case int8:
		return e.encodeInt64(int64(val))
	case int16:
		return e.encodeInt64(int64(val))
	case int32:
		return e.encodeInt64(int64(val))
	case int64:
		return e.encodeInt64(val)

	case uint:
		if uint64(val) > math.MaxInt64 {
			return fmt.Errorf("uint value %d exceeds max int64", val)
		}
		return e.encodeInt64(int64(val))
	case uint8:
		return e.encodeInt64(int64(val))
	case uint16:
		return e.encodeInt64(int64(val))
	case uint32:
		return e.encodeInt64(int64(val))
	case uint64:
		if val > math.MaxInt64 {
			return fmt.Errorf("uint64 value %d exceeds max int64", val)
		}
		return e.encodeInt64(int64(val))

	case float32:
		return e.encodeFloat64(float64(val))
	case float64:
		return e.encodeFloat64(val)

	case string:
		return e.encodeString(val)

	case []byte:
		return e.encodeBytes(val)

	case []any:
		return e.encodeList(val)

	case []string:
		list := make([]any, len(val))
		for i, s := range val {
			list[i] = s
		}
		return e.encodeList(list)

	case []int64:
		list := make([]any, len(val))
		for i, n := range val {
			list[i] = n
		}
		return e.encodeList(list)

	case []int:
		list := make([]any, len(val))
		for i, n := range val {
			list[i] = n
		}
		return e.encodeList(list)

	case map[string]any:
		return e.encodeMap(val)

	case Structure:
		return e.encodeStructure(val)

	case *Structure:
		if val == nil {
			return e.writeBytes([]byte{MarkerNull})
		}
		return e.encodeStructure(*val)

	default:
		return fmt.Errorf("unsupported packstream type: %T", v)
	}
}

func (e *Encoder) writeBytes(b []byte) error {
	_, err := e.w.Write(b)
	return err
}

func (e *Encoder) encodeFloat64(val float64) error {
	buf := make([]byte, 9)
	buf[0] = MarkerFloat64
	binary.BigEndian.PutUint64(buf[1:], math.Float64bits(val))
	return e.writeBytes(buf)
}

func (e *Encoder) encodeInt64(val int64) error {
	// TinyInt: -16 to +127
	if val >= -16 && val <= 127 {
		return e.writeBytes([]byte{byte(val)})
	}
	// Int8: -128 to -17
	if val >= math.MinInt8 && val <= math.MaxInt8 {
		return e.writeBytes([]byte{MarkerInt8, byte(int8(val))})
	}
	// Int16: -32768 to 32767
	if val >= math.MinInt16 && val <= math.MaxInt16 {
		buf := make([]byte, 3)
		buf[0] = MarkerInt16
		binary.BigEndian.PutUint16(buf[1:], uint16(val))
		return e.writeBytes(buf)
	}
	// Int32: -2147483648 to 2147483647
	if val >= math.MinInt32 && val <= math.MaxInt32 {
		buf := make([]byte, 5)
		buf[0] = MarkerInt32
		binary.BigEndian.PutUint32(buf[1:], uint32(val))
		return e.writeBytes(buf)
	}
	// Int64
	buf := make([]byte, 9)
	buf[0] = MarkerInt64
	binary.BigEndian.PutUint64(buf[1:], uint64(val))
	return e.writeBytes(buf)
}

func (e *Encoder) encodeString(s string) error {
	length := len(s)
	if length <= 15 {
		if err := e.writeBytes([]byte{MarkerTinyString | byte(length)}); err != nil {
			return err
		}
	} else if length <= math.MaxUint8 {
		if err := e.writeBytes([]byte{MarkerString8, byte(length)}); err != nil {
			return err
		}
	} else if length <= math.MaxUint16 {
		buf := make([]byte, 3)
		buf[0] = MarkerString16
		binary.BigEndian.PutUint16(buf[1:], uint16(length))
		if err := e.writeBytes(buf); err != nil {
			return err
		}
	} else if length <= math.MaxUint32 {
		buf := make([]byte, 5)
		buf[0] = MarkerString32
		binary.BigEndian.PutUint32(buf[1:], uint32(length))
		if err := e.writeBytes(buf); err != nil {
			return err
		}
	} else {
		return fmt.Errorf("string length %d exceeds max uint32", length)
	}
	return e.writeBytes([]byte(s))
}

func (e *Encoder) encodeBytes(b []byte) error {
	length := len(b)
	if length <= math.MaxUint8 {
		if err := e.writeBytes([]byte{MarkerBytes8, byte(length)}); err != nil {
			return err
		}
	} else if length <= math.MaxUint16 {
		buf := make([]byte, 3)
		buf[0] = MarkerBytes16
		binary.BigEndian.PutUint16(buf[1:], uint16(length))
		if err := e.writeBytes(buf); err != nil {
			return err
		}
	} else if length <= math.MaxUint32 {
		buf := make([]byte, 5)
		buf[0] = MarkerBytes32
		binary.BigEndian.PutUint32(buf[1:], uint32(length))
		if err := e.writeBytes(buf); err != nil {
			return err
		}
	} else {
		return fmt.Errorf("byte slice length %d exceeds max uint32", length)
	}
	return e.writeBytes(b)
}

func (e *Encoder) encodeList(list []any) error {
	length := len(list)
	if length <= 15 {
		if err := e.writeBytes([]byte{MarkerTinyList | byte(length)}); err != nil {
			return err
		}
	} else if length <= math.MaxUint8 {
		if err := e.writeBytes([]byte{MarkerList8, byte(length)}); err != nil {
			return err
		}
	} else if length <= math.MaxUint16 {
		buf := make([]byte, 3)
		buf[0] = MarkerList16
		binary.BigEndian.PutUint16(buf[1:], uint16(length))
		if err := e.writeBytes(buf); err != nil {
			return err
		}
	} else if length <= math.MaxUint32 {
		buf := make([]byte, 5)
		buf[0] = MarkerList32
		binary.BigEndian.PutUint32(buf[1:], uint32(length))
		if err := e.writeBytes(buf); err != nil {
			return err
		}
	} else {
		return fmt.Errorf("list length %d exceeds max uint32", length)
	}

	for _, item := range list {
		if err := e.Encode(item); err != nil {
			return err
		}
	}
	return nil
}

func (e *Encoder) encodeMap(m map[string]any) error {
	length := len(m)
	if length <= 15 {
		if err := e.writeBytes([]byte{MarkerTinyMap | byte(length)}); err != nil {
			return err
		}
	} else if length <= math.MaxUint8 {
		if err := e.writeBytes([]byte{MarkerMap8, byte(length)}); err != nil {
			return err
		}
	} else if length <= math.MaxUint16 {
		buf := make([]byte, 3)
		buf[0] = MarkerMap16
		binary.BigEndian.PutUint16(buf[1:], uint16(length))
		if err := e.writeBytes(buf); err != nil {
			return err
		}
	} else if length <= math.MaxUint32 {
		buf := make([]byte, 5)
		buf[0] = MarkerMap32
		binary.BigEndian.PutUint32(buf[1:], uint32(length))
		if err := e.writeBytes(buf); err != nil {
			return err
		}
	} else {
		return fmt.Errorf("map length %d exceeds max uint32", length)
	}

	for k, v := range m {
		if err := e.encodeString(k); err != nil {
			return err
		}
		if err := e.Encode(v); err != nil {
			return err
		}
	}
	return nil
}

func (e *Encoder) encodeStructure(s Structure) error {
	length := len(s.Fields)
	if length <= 15 {
		if err := e.writeBytes([]byte{MarkerTinyStruct | byte(length), s.Tag}); err != nil {
			return err
		}
	} else if length <= math.MaxUint8 {
		if err := e.writeBytes([]byte{MarkerStruct8, byte(length), s.Tag}); err != nil {
			return err
		}
	} else if length <= math.MaxUint16 {
		buf := make([]byte, 4)
		buf[0] = MarkerStruct16
		binary.BigEndian.PutUint16(buf[1:3], uint16(length))
		buf[3] = s.Tag
		if err := e.writeBytes(buf); err != nil {
			return err
		}
	} else {
		return fmt.Errorf("structure field count %d exceeds max uint16", length)
	}

	for _, field := range s.Fields {
		if err := e.Encode(field); err != nil {
			return err
		}
	}
	return nil
}

// Decoder decodes values from PackStream format.
type Decoder struct {
	r io.Reader
}

// NewDecoder creates a new PackStream decoder.
func NewDecoder(r io.Reader) *Decoder {
	return &Decoder{r: r}
}

// Decode reads and decodes the next value from the stream.
func (d *Decoder) Decode() (any, error) {
	marker, err := d.readByte()
	if err != nil {
		return nil, err
	}

	// TinyInt positive: 0x00 .. 0x7F
	if marker <= 0x7F {
		return int64(marker), nil
	}

	// TinyInt negative: 0xF0 .. 0xFF
	if marker >= 0xF0 {
		return int64(int8(marker)), nil
	}

	// TinyString: 0x80 .. 0x8F
	if marker >= 0x80 && marker <= 0x8F {
		length := int(marker & 0x0F)
		return d.readString(length)
	}

	// TinyList: 0x90 .. 0x9F
	if marker >= 0x90 && marker <= 0x9F {
		length := int(marker & 0x0F)
		return d.readList(length)
	}

	// TinyMap: 0xA0 .. 0xAF
	if marker >= 0xA0 && marker <= 0xAF {
		length := int(marker & 0x0F)
		return d.readMap(length)
	}

	// TinyStruct: 0xB0 .. 0xBF
	if marker >= 0xB0 && marker <= 0xBF {
		length := int(marker & 0x0F)
		return d.readStructure(length)
	}

	switch marker {
	case MarkerNull:
		return nil, nil
	case MarkerFloat64:
		var buf [8]byte
		if _, err := io.ReadFull(d.r, buf[:]); err != nil {
			return nil, err
		}
		bits := binary.BigEndian.Uint64(buf[:])
		return math.Float64frombits(bits), nil
	case MarkerFalse:
		return false, nil
	case MarkerTrue:
		return true, nil

	case MarkerInt8:
		b, err := d.readByte()
		if err != nil {
			return nil, err
		}
		return int64(int8(b)), nil

	case MarkerInt16:
		var buf [2]byte
		if _, err := io.ReadFull(d.r, buf[:]); err != nil {
			return nil, err
		}
		return int64(int16(binary.BigEndian.Uint16(buf[:]))), nil

	case MarkerInt32:
		var buf [4]byte
		if _, err := io.ReadFull(d.r, buf[:]); err != nil {
			return nil, err
		}
		return int64(int32(binary.BigEndian.Uint32(buf[:]))), nil

	case MarkerInt64:
		var buf [8]byte
		if _, err := io.ReadFull(d.r, buf[:]); err != nil {
			return nil, err
		}
		return int64(binary.BigEndian.Uint64(buf[:])), nil

	case MarkerBytes8:
		length, err := d.readUint8()
		if err != nil {
			return nil, err
		}
		return d.readBytes(int(length))

	case MarkerBytes16:
		length, err := d.readUint16()
		if err != nil {
			return nil, err
		}
		return d.readBytes(int(length))

	case MarkerBytes32:
		length, err := d.readUint32()
		if err != nil {
			return nil, err
		}
		return d.readBytes(int(length))

	case MarkerString8:
		length, err := d.readUint8()
		if err != nil {
			return nil, err
		}
		return d.readString(int(length))

	case MarkerString16:
		length, err := d.readUint16()
		if err != nil {
			return nil, err
		}
		return d.readString(int(length))

	case MarkerString32:
		length, err := d.readUint32()
		if err != nil {
			return nil, err
		}
		return d.readString(int(length))

	case MarkerList8:
		length, err := d.readUint8()
		if err != nil {
			return nil, err
		}
		return d.readList(int(length))

	case MarkerList16:
		length, err := d.readUint16()
		if err != nil {
			return nil, err
		}
		return d.readList(int(length))

	case MarkerList32:
		length, err := d.readUint32()
		if err != nil {
			return nil, err
		}
		return d.readList(int(length))

	case MarkerMap8:
		length, err := d.readUint8()
		if err != nil {
			return nil, err
		}
		return d.readMap(int(length))

	case MarkerMap16:
		length, err := d.readUint16()
		if err != nil {
			return nil, err
		}
		return d.readMap(int(length))

	case MarkerMap32:
		length, err := d.readUint32()
		if err != nil {
			return nil, err
		}
		return d.readMap(int(length))

	case MarkerStruct8:
		length, err := d.readUint8()
		if err != nil {
			return nil, err
		}
		return d.readStructure(int(length))

	case MarkerStruct16:
		length, err := d.readUint16()
		if err != nil {
			return nil, err
		}
		return d.readStructure(int(length))

	default:
		return nil, fmt.Errorf("unknown packstream marker: 0x%02X", marker)
	}
}

func (d *Decoder) readByte() (byte, error) {
	var buf [1]byte
	_, err := io.ReadFull(d.r, buf[:])
	return buf[0], err
}

func (d *Decoder) readUint8() (uint8, error) {
	b, err := d.readByte()
	return uint8(b), err
}

func (d *Decoder) readUint16() (uint16, error) {
	var buf [2]byte
	_, err := io.ReadFull(d.r, buf[:])
	return binary.BigEndian.Uint16(buf[:]), err
}

func (d *Decoder) readUint32() (uint32, error) {
	var buf [4]byte
	_, err := io.ReadFull(d.r, buf[:])
	return binary.BigEndian.Uint32(buf[:]), err
}

func (d *Decoder) readBytes(n int) ([]byte, error) {
	buf := make([]byte, n)
	if _, err := io.ReadFull(d.r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func (d *Decoder) readString(n int) (string, error) {
	buf, err := d.readBytes(n)
	if err != nil {
		return "", err
	}
	return string(buf), nil
}

func (d *Decoder) readList(size int) ([]any, error) {
	list := make([]any, size)
	for i := range size {
		item, err := d.Decode()
		if err != nil {
			return nil, err
		}
		list[i] = item
	}
	return list, nil
}

func (d *Decoder) readMap(size int) (map[string]any, error) {
	m := make(map[string]any, size)
	for range size {
		keyVal, err := d.Decode()
		if err != nil {
			return nil, err
		}
		key, ok := keyVal.(string)
		if !ok {
			return nil, errors.New("map key is not a string")
		}
		val, err := d.Decode()
		if err != nil {
			return nil, err
		}
		m[key] = val
	}
	return m, nil
}

func (d *Decoder) readStructure(fieldCount int) (Structure, error) {
	tag, err := d.readByte()
	if err != nil {
		return Structure{}, err
	}
	fields := make([]any, fieldCount)
	for i := range fieldCount {
		f, err := d.Decode()
		if err != nil {
			return Structure{}, err
		}
		fields[i] = f
	}
	return Structure{
		Tag:    tag,
		Fields: fields,
	}, nil
}

// EncodeToBytes is a helper to encode a value directly to a byte slice.
func EncodeToBytes(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := NewEncoder(&buf)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// DecodeFromBytes is a helper to decode a value directly from a byte slice.
func DecodeFromBytes(b []byte) (any, error) {
	dec := NewDecoder(bytes.NewReader(b))
	return dec.Decode()
}
