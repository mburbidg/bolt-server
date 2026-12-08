package packstream_test

import (
	"bytes"
	"math"
	"reflect"
	"testing"

	"github.com/mburbidg/bolt-server/packstream"
)

func TestPackStreamPrimitives(t *testing.T) {
	tests := []struct {
		name  string
		input any
	}{
		{"nil", nil},
		{"true", true},
		{"false", false},
		{"tiny int zero", int64(0)},
		{"tiny int positive", int64(42)},
		{"tiny int boundary pos", int64(127)},
		{"tiny int boundary neg", int64(-16)},
		{"int8 min", int64(-128)},
		{"int8 neg", int64(-17)},
		{"int16 pos", int64(300)},
		{"int16 neg", int64(-1000)},
		{"int32 pos", int64(100000)},
		{"int32 neg", int64(-100000)},
		{"int64 max", int64(math.MaxInt64)},
		{"int64 min", int64(math.MinInt64)},
		{"float64", float64(3.14159265359)},
		{"tiny string", "hello"},
		{"empty string", ""},
		{"string8", string(make([]byte, 20))},
		{"bytes tiny", []byte("hello")},
		{"bytes empty", []byte{}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b, err := packstream.EncodeToBytes(tc.input)
			if err != nil {
				t.Fatalf("EncodeToBytes failed: %v", err)
			}
			got, err := packstream.DecodeFromBytes(b)
			if err != nil {
				t.Fatalf("DecodeFromBytes failed: %v", err)
			}

			if !reflect.DeepEqual(got, tc.input) {
				t.Errorf("got %v (%T), want %v (%T)", got, got, tc.input, tc.input)
			}
		})
	}
}

func TestPackStreamContainers(t *testing.T) {
	t.Run("list", func(t *testing.T) {
		list := []any{"apple", int64(1), true, nil, []any{"inner"}}
		b, err := packstream.EncodeToBytes(list)
		if err != nil {
			t.Fatalf("Encode failed: %v", err)
		}
		got, err := packstream.DecodeFromBytes(b)
		if err != nil {
			t.Fatalf("Decode failed: %v", err)
		}
		if !reflect.DeepEqual(got, list) {
			t.Errorf("got %#v, want %#v", got, list)
		}
	})

	t.Run("map", func(t *testing.T) {
		m := map[string]any{
			"name": "Alice",
			"age":  int64(30),
			"tags": []any{"admin", "user"},
		}
		b, err := packstream.EncodeToBytes(m)
		if err != nil {
			t.Fatalf("Encode failed: %v", err)
		}
		got, err := packstream.DecodeFromBytes(b)
		if err != nil {
			t.Fatalf("Decode failed: %v", err)
		}
		if !reflect.DeepEqual(got, m) {
			t.Errorf("got %#v, want %#v", got, m)
		}
	})

	t.Run("structure", func(t *testing.T) {
		st := packstream.Structure{
			Tag:    0x70, // SUCCESS
			Fields: []any{map[string]any{"server": "Bolt/5.4", "connection_id": "bolt-1"}},
		}
		b, err := packstream.EncodeToBytes(st)
		if err != nil {
			t.Fatalf("Encode failed: %v", err)
		}
		got, err := packstream.DecodeFromBytes(b)
		if err != nil {
			t.Fatalf("Decode failed: %v", err)
		}
		if !reflect.DeepEqual(got, st) {
			t.Errorf("got %#v, want %#v", got, st)
		}
	})
}

func TestPackStreamStream(t *testing.T) {
	var buf bytes.Buffer
	enc := packstream.NewEncoder(&buf)
	if err := enc.Encode("first"); err != nil {
		t.Fatal(err)
	}
	if err := enc.Encode(int64(42)); err != nil {
		t.Fatal(err)
	}
	if err := enc.Encode(false); err != nil {
		t.Fatal(err)
	}

	dec := packstream.NewDecoder(&buf)
	v1, err := dec.Decode()
	if err != nil || v1 != "first" {
		t.Fatalf("v1 = %v, err = %v", v1, err)
	}
	v2, err := dec.Decode()
	if err != nil || v2 != int64(42) {
		t.Fatalf("v2 = %v, err = %v", v2, err)
	}
	v3, err := dec.Decode()
	if err != nil || v3 != false {
		t.Fatalf("v3 = %v, err = %v", v3, err)
	}
}
