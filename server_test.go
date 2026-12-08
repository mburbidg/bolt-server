package bolt_test

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/mburbidg/bolt-server"
	"github.com/mburbidg/bolt-server/framing"
	"github.com/mburbidg/bolt-server/handshake"
	"github.com/mburbidg/bolt-server/messages"
	"github.com/mburbidg/bolt-server/packstream"
	"github.com/mburbidg/bolt-server/types"
)

// clientHelper manages a test client connection.
type clientHelper struct {
	conn   net.Conn
	reader *framing.ChunkReader
	writer *framing.ChunkWriter
	enc    *packstream.Encoder
	dec    *packstream.Decoder
}

func connectClient(t *testing.T, addr string, reqVer handshake.Version) *clientHelper {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("failed to dial server: %v", err)
	}

	// 1. Send Handshake
	var hsBuf [20]byte
	copy(hsBuf[0:4], handshake.MagicBoltIdentification[:])
	prop1 := reqVer.ToBytes()
	copy(hsBuf[4:8], prop1[:])
	// Remaining 3 proposals are 0
	if _, err := conn.Write(hsBuf[:]); err != nil {
		t.Fatalf("failed to write handshake: %v", err)
	}

	// 2. Read Server Version response (4 bytes)
	var respVer [4]byte
	if _, err := conn.Read(respVer[:]); err != nil {
		t.Fatalf("failed to read handshake response: %v", err)
	}
	agreed := handshake.VersionFromBytes(respVer)
	if agreed.Major == 0 {
		t.Fatalf("server rejected version negotiation")
	}

	cr := framing.NewChunkReader(conn)
	cw := framing.NewChunkWriter(conn)

	return &clientHelper{
		conn:   conn,
		reader: cr,
		writer: cw,
		enc:    packstream.NewEncoder(cw),
		dec:    packstream.NewDecoder(cr),
	}
}

func (c *clientHelper) Send(msg messages.Message) error {
	st := msg.ToStructure()
	if err := c.enc.Encode(st); err != nil {
		return err
	}
	return c.writer.FlushMessage()
}

func (c *clientHelper) Receive() (messages.Message, error) {
	msgBytes, err := c.reader.ReadFullMessage()
	if err != nil {
		return nil, err
	}
	dec := packstream.NewDecoder(bytes.NewReader(msgBytes))
	val, err := dec.Decode()
	if err != nil {
		return nil, err
	}
	st, ok := val.(packstream.Structure)
	if !ok {
		return nil, fmt.Errorf("expected structure, got %T", val)
	}
	return messages.DecodeMessage(st)
}

func (c *clientHelper) Close() {
	_ = c.conn.Close()
}

func startTestServer(t *testing.T, db bolt.Database, auth bolt.Authenticator) (*bolt.Server, string) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	addr := l.Addr().String()

	opts := []bolt.Option{
		bolt.WithServerAgent("TestBolt/5.4"),
	}
	if auth != nil {
		opts = append(opts, bolt.WithAuthenticator(auth))
	}

	srv := bolt.NewServer(db, opts...)
	go func() {
		_ = srv.Serve(l)
	}()

	t.Cleanup(func() {
		_ = srv.Close()
	})

	return srv, addr
}

func TestServerHandshakeAndAuthentication(t *testing.T) {
	auth := bolt.AuthenticatorFunc(func(ctx context.Context, credentials map[string]any) (bolt.AuthInfo, error) {
		if credentials["principal"] == "neo4j" && credentials["credentials"] == "secret" {
			return bolt.AuthInfo{Principal: "neo4j", Roles: []string{"admin"}}, nil
		}
		return bolt.AuthInfo{}, bolt.NewAuthenticationError("invalid credentials")
	})

	dummyDb := bolt.NewSimpleDatabase(func(ctx context.Context, query string, params map[string]any) ([]string, [][]any, map[string]any, error) {
		return []string{"num"}, [][]any{{int64(42)}}, map[string]any{"type": "r"}, nil
	})

	_, addr := startTestServer(t, dummyDb, auth)

	// Test 1: Successful Bolt 5.1+ HELLO + LOGON
	t.Run("successful logon", func(t *testing.T) {
		c := connectClient(t, addr, handshake.Version{Major: 5, Minor: 4})
		defer c.Close()

		// Send HELLO
		if err := c.Send(messages.HelloMessage{Extra: map[string]any{"user_agent": "test-client"}}); err != nil {
			t.Fatal(err)
		}
		resp, err := c.Receive()
		if err != nil {
			t.Fatal(err)
		}
		succ, ok := resp.(messages.SuccessMessage)
		if !ok {
			t.Fatalf("expected SUCCESS, got %#v", resp)
		}
		if succ.Metadata["server"] != "TestBolt/5.4" {
			t.Errorf("expected server agent TestBolt/5.4, got %v", succ.Metadata["server"])
		}

		// Send LOGON
		if err := c.Send(messages.LogonMessage{
			Auth: map[string]any{"scheme": "basic", "principal": "neo4j", "credentials": "secret"},
		}); err != nil {
			t.Fatal(err)
		}
		resp, err = c.Receive()
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := resp.(messages.SuccessMessage); !ok {
			t.Fatalf("expected SUCCESS on logon, got %#v", resp)
		}
	})

	// Test 2: Failed LOGON
	t.Run("failed logon", func(t *testing.T) {
		c := connectClient(t, addr, handshake.Version{Major: 5, Minor: 4})
		defer c.Close()

		_ = c.Send(messages.HelloMessage{Extra: map[string]any{"user_agent": "test-client"}})
		_, _ = c.Receive()

		_ = c.Send(messages.LogonMessage{
			Auth: map[string]any{"scheme": "basic", "principal": "neo4j", "credentials": "wrong"},
		})
		resp, err := c.Receive()
		if err != nil {
			t.Fatal(err)
		}
		fail, ok := resp.(messages.FailureMessage)
		if !ok {
			t.Fatalf("expected FAILURE, got %#v", resp)
		}
		if fail.Code() != bolt.CodeAuthenticationError {
			t.Errorf("got code %q, want %q", fail.Code(), bolt.CodeAuthenticationError)
		}
	})
}

func TestServerQueryExecutionAndStreaming(t *testing.T) {
	mockDb := bolt.NewSimpleDatabase(func(ctx context.Context, query string, params map[string]any) ([]string, [][]any, map[string]any, error) {
		switch query {
		case "RETURN 1 AS n":
			return []string{"n"}, [][]any{{int64(1)}}, map[string]any{"type": "r"}, nil
		case "RETURN nodes":
			node1 := types.Node{ID: 1, Labels: []string{"User"}, Props: map[string]any{"name": "Alice"}, ElementID: "4:node:1"}
			node2 := types.Node{ID: 2, Labels: []string{"User"}, Props: map[string]any{"name": "Bob"}, ElementID: "4:node:2"}
			node3 := types.Node{ID: 3, Labels: []string{"User"}, Props: map[string]any{"name": "Charlie"}, ElementID: "4:node:3"}
			return []string{"node"}, [][]any{{node1}, {node2}, {node3}}, map[string]any{"type": "r"}, nil
		case "FAIL":
			return nil, nil, nil, bolt.NewSyntaxError("syntax error at position 0")
		default:
			return []string{"result"}, [][]any{{query}}, nil, nil
		}
	})

	_, addr := startTestServer(t, mockDb, bolt.NoAuthAuthenticator)

	c := connectClient(t, addr, handshake.Version{Major: 5, Minor: 4})
	defer c.Close()

	// Authenticate
	_ = c.Send(messages.HelloMessage{Extra: map[string]any{"user_agent": "test-client"}})
	_, _ = c.Receive()
	_ = c.Send(messages.LogonMessage{Auth: map[string]any{"principal": "test"}})
	_, _ = c.Receive()

	// 1. RUN query and PULL all
	if err := c.Send(messages.RunMessage{Query: "RETURN 1 AS n"}); err != nil {
		t.Fatal(err)
	}
	runSucc, err := c.Receive()
	if err != nil {
		t.Fatal(err)
	}
	fields := runSucc.(messages.SuccessMessage).Metadata["fields"].([]any)
	if len(fields) != 1 || fields[0] != "n" {
		t.Fatalf("unexpected fields: %v", fields)
	}

	if err := c.Send(messages.PullMessage{Extra: map[string]any{"n": int64(-1)}}); err != nil {
		t.Fatal(err)
	}
	recMsg, err := c.Receive()
	if err != nil {
		t.Fatal(err)
	}
	rec := recMsg.(messages.RecordMessage)
	if rec.Fields[0] != int64(1) {
		t.Errorf("record value: got %v, want 1", rec.Fields[0])
	}
	pullSucc, err := c.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if hasMore, _ := pullSucc.(messages.SuccessMessage).Metadata["has_more"].(bool); hasMore {
		t.Errorf("expected has_more=false")
	}

	// 2. Pagination streaming: PULL n=2 then PULL n=2
	if err := c.Send(messages.RunMessage{Query: "RETURN nodes"}); err != nil {
		t.Fatal(err)
	}
	_, _ = c.Receive()

	// PULL n=2
	_ = c.Send(messages.PullMessage{Extra: map[string]any{"n": int64(2)}})
	rec1, _ := c.Receive()
	rec2, _ := c.Receive()
	p1Succ, _ := c.Receive()

	if len(rec1.(messages.RecordMessage).Fields) == 0 || len(rec2.(messages.RecordMessage).Fields) == 0 {
		t.Fatalf("expected records")
	}
	if hasMore, _ := p1Succ.(messages.SuccessMessage).Metadata["has_more"].(bool); !hasMore {
		t.Errorf("expected has_more=true for batch 1")
	}

	// PULL remaining
	_ = c.Send(messages.PullMessage{Extra: map[string]any{"n": int64(2)}})
	rec3, _ := c.Receive()
	p2Succ, _ := c.Receive()

	if len(rec3.(messages.RecordMessage).Fields) == 0 {
		t.Fatalf("expected 3rd record")
	}
	if hasMore, _ := p2Succ.(messages.SuccessMessage).Metadata["has_more"].(bool); hasMore {
		t.Errorf("expected has_more=false for final batch")
	}

	// 3. Error and Reset handling
	_ = c.Send(messages.RunMessage{Query: "FAIL"})
	failResp, _ := c.Receive()
	failMsg, ok := failResp.(messages.FailureMessage)
	if !ok || failMsg.Code() != bolt.CodeSyntaxError {
		t.Fatalf("expected syntax error failure, got %#v", failResp)
	}

	// In FAILED state, sending RUN should get IGNORED
	_ = c.Send(messages.RunMessage{Query: "RETURN 1 AS n"})
	ignResp, _ := c.Receive()
	if _, ok := ignResp.(messages.IgnoredMessage); !ok {
		t.Fatalf("expected IGNORED, got %#v", ignResp)
	}

	// Sending RESET recovers connection to READY
	_ = c.Send(messages.ResetMessage{})
	resetResp, _ := c.Receive()
	if _, ok := resetResp.(messages.SuccessMessage); !ok {
		t.Fatalf("expected SUCCESS on RESET, got %#v", resetResp)
	}

	// Now RUN succeeds again
	_ = c.Send(messages.RunMessage{Query: "RETURN 1 AS n"})
	runRecovered, _ := c.Receive()
	if _, ok := runRecovered.(messages.SuccessMessage); !ok {
		t.Fatalf("expected SUCCESS after RESET recovery, got %#v", runRecovered)
	}
	_ = c.Send(messages.PullMessage{Extra: map[string]any{"n": int64(-1)}})
	_, _ = c.Receive()
	_, _ = c.Receive()
}

func TestExplicitTransactions(t *testing.T) {
	mockDb := bolt.NewSimpleDatabase(func(ctx context.Context, query string, params map[string]any) ([]string, [][]any, map[string]any, error) {
		return []string{"res"}, [][]any{{"ok"}}, nil, nil
	})

	_, addr := startTestServer(t, mockDb, bolt.NoAuthAuthenticator)

	c := connectClient(t, addr, handshake.Version{Major: 5, Minor: 4})
	defer c.Close()

	_ = c.Send(messages.HelloMessage{})
	_, _ = c.Receive()
	_ = c.Send(messages.LogonMessage{})
	_, _ = c.Receive()

	// BEGIN -> RUN -> PULL -> COMMIT
	if err := c.Send(messages.BeginMessage{Extra: map[string]any{"db": "neo4j"}}); err != nil {
		t.Fatal(err)
	}
	bSucc, _ := c.Receive()
	if _, ok := bSucc.(messages.SuccessMessage); !ok {
		t.Fatalf("expected SUCCESS on BEGIN, got %#v", bSucc)
	}

	_ = c.Send(messages.RunMessage{Query: "CREATE (n:Person)"})
	rSucc, _ := c.Receive()
	if _, ok := rSucc.(messages.SuccessMessage); !ok {
		t.Fatalf("expected SUCCESS on RUN in tx, got %#v", rSucc)
	}

	_ = c.Send(messages.PullMessage{Extra: map[string]any{"n": int64(-1)}})
	_, _ = c.Receive() // RECORD
	_, _ = c.Receive() // SUCCESS

	_ = c.Send(messages.CommitMessage{})
	cSucc, _ := c.Receive()
	if _, ok := cSucc.(messages.SuccessMessage); !ok {
		t.Fatalf("expected SUCCESS on COMMIT, got %#v", cSucc)
	}
}

func TestPipelinedRequestsAndComplexTypes(t *testing.T) {
	node := types.Node{
		ID:        100,
		Labels:    []string{"Movie"},
		Props:     map[string]any{"title": "The Matrix", "released": int64(1999)},
		ElementID: "4:movie:100",
	}
	rel := types.Relationship{
		ID:                 500,
		StartNodeID:        100,
		EndNodeID:          101,
		Type:               "ACTED_IN",
		Props:              map[string]any{"roles": []any{"Neo"}},
		ElementID:          "4:rel:500",
		StartNodeElementID: "4:movie:100",
		EndNodeElementID:   "4:person:101",
	}
	point := types.Point2D{SRID: 4326, X: 37.7749, Y: -122.4194}
	date := types.Date{Days: 19000}

	mockDb := bolt.NewSimpleDatabase(func(ctx context.Context, query string, params map[string]any) ([]string, [][]any, map[string]any, error) {
		return []string{"node", "rel", "point", "date"}, [][]any{{node, rel, point, date}}, nil, nil
	})

	_, addr := startTestServer(t, mockDb, bolt.NoAuthAuthenticator)

	c := connectClient(t, addr, handshake.Version{Major: 5, Minor: 4})
	defer c.Close()

	// Pipeline HELLO + LOGON
	_ = c.Send(messages.HelloMessage{})
	_ = c.Send(messages.LogonMessage{})

	hResp, _ := c.Receive()
	if _, ok := hResp.(messages.SuccessMessage); !ok {
		t.Fatalf("expected HELLO success, got %#v", hResp)
	}
	lResp, _ := c.Receive()
	if _, ok := lResp.(messages.SuccessMessage); !ok {
		t.Fatalf("expected LOGON success, got %#v", lResp)
	}

	// Pipeline RUN + PULL
	_ = c.Send(messages.RunMessage{Query: "MATCH (n)-[r]->() RETURN n, r"})
	_ = c.Send(messages.PullMessage{Extra: map[string]any{"n": int64(1)}})

	rResp, _ := c.Receive()
	if _, ok := rResp.(messages.SuccessMessage); !ok {
		t.Fatalf("expected RUN success, got %#v", rResp)
	}

	recResp, _ := c.Receive()
	rec, ok := recResp.(messages.RecordMessage)
	if !ok {
		t.Fatalf("expected RECORD, got %#v", recResp)
	}
	if len(rec.Fields) != 4 {
		t.Fatalf("expected 4 fields in record, got %d", len(rec.Fields))
	}

	pResp, _ := c.Receive()
	if _, ok := pResp.(messages.SuccessMessage); !ok {
		t.Fatalf("expected PULL success, got %#v", pResp)
	}
}

func TestServerGracefulShutdown(t *testing.T) {
	mockDb := bolt.NewSimpleDatabase(func(ctx context.Context, query string, params map[string]any) ([]string, [][]any, map[string]any, error) {
		return []string{"v"}, [][]any{{int64(1)}}, nil, nil
	})

	srv, addr := startTestServer(t, mockDb, bolt.NoAuthAuthenticator)

	c := connectClient(t, addr, handshake.Version{Major: 5, Minor: 4})

	_ = c.Send(messages.HelloMessage{})
	_, _ = c.Receive()
	_ = c.Send(messages.LogonMessage{})
	_, _ = c.Receive()

	// Client sends GOODBYE and closes connection
	_ = c.Send(messages.GoodbyeMessage{})
	c.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()

	err := srv.Shutdown(ctx)
	if err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}
}
