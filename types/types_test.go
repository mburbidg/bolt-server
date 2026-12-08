package types_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/mburbidg/bolt-server/packstream"
	"github.com/mburbidg/bolt-server/types"
)

func TestNodePacking(t *testing.T) {
	node := types.Node{
		ID:        42,
		Labels:    []string{"Person", "Actor"},
		Props:     map[string]any{"name": "Keanu", "born": int64(1964)},
		ElementID: "4:node:42",
	}

	packed, err := types.PackValue(node)
	if err != nil {
		t.Fatalf("PackValue failed: %v", err)
	}

	st, ok := packed.(packstream.Structure)
	if !ok {
		t.Fatalf("expected Structure, got %T", packed)
	}

	if st.Tag != types.TagNode {
		t.Errorf("expected tag %c, got %c", types.TagNode, st.Tag)
	}

	bytes, err := packstream.EncodeToBytes(st)
	if err != nil {
		t.Fatalf("encode failed: %v", err)
	}

	decoded, err := packstream.DecodeFromBytes(bytes)
	if err != nil {
		t.Fatalf("decode failed: %v", err)
	}

	unpacked, err := types.UnpackStructure(decoded.(packstream.Structure))
	if err != nil {
		t.Fatalf("UnpackStructure failed: %v", err)
	}

	unpackedNode, ok := unpacked.(types.Node)
	if !ok {
		t.Fatalf("expected types.Node, got %T", unpacked)
	}

	if unpackedNode.ID != node.ID || unpackedNode.ElementID != node.ElementID {
		t.Errorf("mismatch: got %#v, want %#v", unpackedNode, node)
	}
	if !reflect.DeepEqual(unpackedNode.Labels, node.Labels) {
		t.Errorf("labels mismatch: got %v, want %v", unpackedNode.Labels, node.Labels)
	}
}

func TestTimeAndPoints(t *testing.T) {
	p2 := types.Point2D{SRID: 4326, X: 12.34, Y: 56.78}
	packedP2, err := types.PackValue(p2)
	if err != nil {
		t.Fatal(err)
	}
	b, err := packstream.EncodeToBytes(packedP2)
	if err != nil {
		t.Fatal(err)
	}
	dec, err := packstream.DecodeFromBytes(b)
	if err != nil {
		t.Fatal(err)
	}
	unpackedP2, err := types.UnpackStructure(dec.(packstream.Structure))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(unpackedP2, p2) {
		t.Errorf("got %#v, want %#v", unpackedP2, p2)
	}

	now := time.Now()
	packedTime, err := types.PackValue(now)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := packedTime.(packstream.Structure); !ok {
		t.Errorf("expected structure for time.Time, got %T", packedTime)
	}
}
