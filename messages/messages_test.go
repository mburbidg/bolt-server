package messages_test

import (
	"reflect"
	"testing"

	"github.com/mburbidg/bolt-server/messages"
	"github.com/mburbidg/bolt-server/packstream"
)

func roundtripMessage(t *testing.T, msg messages.Message) messages.Message {
	t.Helper()
	st := msg.ToStructure()
	bytes, err := packstream.EncodeToBytes(st)
	if err != nil {
		t.Fatalf("encode failed: %v", err)
	}

	decoded, err := packstream.DecodeFromBytes(bytes)
	if err != nil {
		t.Fatalf("decode failed: %v", err)
	}

	decodedSt, ok := decoded.(packstream.Structure)
	if !ok {
		t.Fatalf("expected Structure, got %T", decoded)
	}

	res, err := messages.DecodeMessage(decodedSt)
	if err != nil {
		t.Fatalf("DecodeMessage failed: %v", err)
	}
	return res
}

func TestMessageRoundtrip(t *testing.T) {
	t.Run("Hello", func(t *testing.T) {
		msg := messages.HelloMessage{
			Extra: map[string]any{"user_agent": "neo4j-go-driver/5.4"},
		}
		got := roundtripMessage(t, msg)
		if !reflect.DeepEqual(got, msg) {
			t.Errorf("got %#v, want %#v", got, msg)
		}
	})

	t.Run("Logon", func(t *testing.T) {
		msg := messages.LogonMessage{
			Auth: map[string]any{"scheme": "basic", "principal": "neo4j", "credentials": "pass"},
		}
		got := roundtripMessage(t, msg)
		if !reflect.DeepEqual(got, msg) {
			t.Errorf("got %#v, want %#v", got, msg)
		}
	})

	t.Run("Run", func(t *testing.T) {
		msg := messages.RunMessage{
			Query:      "MATCH (n) RETURN n LIMIT $limit",
			Parameters: map[string]any{"limit": int64(10)},
			Extra:      map[string]any{"db": "neo4j"},
		}
		got := roundtripMessage(t, msg)
		if !reflect.DeepEqual(got, msg) {
			t.Errorf("got %#v, want %#v", got, msg)
		}
	})

	t.Run("Pull", func(t *testing.T) {
		msg := messages.PullMessage{
			Extra: map[string]any{"n": int64(100), "qid": int64(1)},
		}
		got := roundtripMessage(t, msg).(messages.PullMessage)
		if got.N() != 100 || got.QID() != 1 {
			t.Errorf("got N=%d, QID=%d, want 100, 1", got.N(), got.QID())
		}
	})

	t.Run("Success", func(t *testing.T) {
		msg := messages.SuccessMessage{
			Metadata: map[string]any{"server": "BoltServer/1.0", "fields": []any{"name", "age"}},
		}
		got := roundtripMessage(t, msg)
		if !reflect.DeepEqual(got, msg) {
			t.Errorf("got %#v, want %#v", got, msg)
		}
	})

	t.Run("Failure", func(t *testing.T) {
		msg := messages.NewFailureMessage("Neo.ClientError.Statement.SyntaxError", "Invalid syntax")
		got := roundtripMessage(t, msg).(messages.FailureMessage)
		if got.Code() != "Neo.ClientError.Statement.SyntaxError" {
			t.Errorf("got code %q", got.Code())
		}
		if got.Message() != "Invalid syntax" {
			t.Errorf("got message %q", got.Message())
		}
	})
}
