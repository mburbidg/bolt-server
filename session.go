package bolt

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/mburbidg/bolt-server/framing"
	"github.com/mburbidg/bolt-server/handshake"
	"github.com/mburbidg/bolt-server/messages"
	"github.com/mburbidg/bolt-server/packstream"
)

// ConnectionSession handles the lifecycle and message exchanges for a single client connection.
type ConnectionSession struct {
	conn         net.Conn
	db           Database
	auth         Authenticator
	version      handshake.Version
	serverAgent  string
	connectionID string
	reader       *framing.ChunkReader
	writer       *framing.ChunkWriter
	enc          *packstream.Encoder
	dec          *packstream.Decoder

	state             State
	authInfo          *AuthInfo
	dbSession         Session
	currentTx         Transaction
	currentStream     ResultStream
	currentStreamMeta map[string]any

	mu     sync.Mutex
	closed bool
}

// NewConnectionSession creates a new connection session.
func NewConnectionSession(
	conn net.Conn,
	db Database,
	auth Authenticator,
	version handshake.Version,
	serverAgent string,
	connectionID string,
) *ConnectionSession {
	if auth == nil {
		auth = NoAuthAuthenticator
	}
	if serverAgent == "" {
		serverAgent = "BoltServer/1.0"
	}
	chunkReader := framing.NewChunkReader(conn)
	chunkWriter := framing.NewChunkWriter(conn)

	return &ConnectionSession{
		conn:         conn,
		db:           db,
		auth:         auth,
		version:      version,
		serverAgent:  serverAgent,
		connectionID: connectionID,
		reader:       chunkReader,
		writer:       chunkWriter,
		enc:          packstream.NewEncoder(chunkWriter),
		dec:          packstream.NewDecoder(chunkReader),
		state:        StateConnected,
	}
}

// Serve reads and processes messages until the connection is closed or defunct.
func (cs *ConnectionSession) Serve(ctx context.Context) error {
	defer cs.Close()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		cs.mu.Lock()
		if cs.state == StateDefunct || cs.closed {
			cs.mu.Unlock()
			return nil
		}
		cs.mu.Unlock()

		// Read next full message from chunked stream
		msgBytes, err := cs.reader.ReadFullMessage()
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return fmt.Errorf("failed to read message chunks: %w", err)
		}

		dec := packstream.NewDecoder(bytes.NewReader(msgBytes))
		val, err := dec.Decode()
		if err != nil {
			if err := cs.handleFailure(NewProtocolError(fmt.Sprintf("failed to decode PackStream: %v", err))); err != nil {
				return err
			}
			continue
		}

		st, ok := val.(packstream.Structure)
		if !ok {
			return cs.handleFailure(NewProtocolError("expected PackStream Structure"))
		}

		msg, err := messages.DecodeMessage(st)
		if err != nil {
			if err := cs.handleFailure(NewProtocolError(err.Error())); err != nil {
				return err
			}
			continue
		}

		if err := cs.processMessage(ctx, msg); err != nil {
			return err
		}
	}
}

func (cs *ConnectionSession) processMessage(ctx context.Context, msg messages.Message) error {
	cs.mu.Lock()
	defer cs.mu.Unlock()

	// Handle GOODBYE in any state
	if _, ok := msg.(messages.GoodbyeMessage); ok {
		cs.state = StateDefunct
		return nil
	}

	// Handle RESET in any state
	if _, ok := msg.(messages.ResetMessage); ok {
		return cs.handleReset(ctx)
	}

	// In FAILED state, all messages except RESET receive IGNORED
	if cs.state == StateFailed {
		return cs.sendResponse(messages.IgnoredMessage{})
	}

	switch cs.state {
	case StateConnected:
		return cs.handleStateConnected(ctx, msg)
	case StateAuthentication:
		return cs.handleStateAuthentication(ctx, msg)
	case StateReady:
		return cs.handleStateReady(ctx, msg)
	case StateStreaming:
		return cs.handleStateStreaming(ctx, msg)
	case StateTxReady:
		return cs.handleStateTxReady(ctx, msg)
	case StateTxStreaming:
		return cs.handleStateTxStreaming(ctx, msg)
	default:
		return cs.handleFailure(NewProtocolError(fmt.Sprintf("unexpected state: %s", cs.state)))
	}
}

func (cs *ConnectionSession) handleStateConnected(ctx context.Context, msg messages.Message) error {
	hello, ok := msg.(messages.HelloMessage)
	if !ok {
		return cs.handleFailure(NewProtocolError(fmt.Sprintf("expected HELLO message, got tag 0x%02X", msg.Tag())))
	}

	// Check if auth credentials were provided inline in HELLO (Bolt 5.0 style)
	if authMap, ok := hello.Extra["auth"].(map[string]any); ok {
		authInfo, err := cs.auth.Authenticate(ctx, authMap)
		if err != nil {
			_ = cs.sendResponse(messages.NewFailureMessage(CodeAuthenticationError, err.Error()))
			cs.state = StateDefunct
			return err
		}
		cs.authInfo = &authInfo
		cs.state = StateReady
		return cs.sendResponse(messages.SuccessMessage{
			Metadata: map[string]any{
				"server":        cs.serverAgent,
				"connection_id": cs.connectionID,
			},
		})
	}

	// In Bolt 5.1+, HELLO transitions to AUTHENTICATION state
	cs.state = StateAuthentication
	return cs.sendResponse(messages.SuccessMessage{
		Metadata: map[string]any{
			"server":        cs.serverAgent,
			"connection_id": cs.connectionID,
		},
	})
}

func (cs *ConnectionSession) handleStateAuthentication(ctx context.Context, msg messages.Message) error {
	switch m := msg.(type) {
	case messages.LogonMessage:
		authInfo, err := cs.auth.Authenticate(ctx, m.Auth)
		if err != nil {
			_ = cs.sendResponse(messages.NewFailureMessage(CodeAuthenticationError, err.Error()))
			cs.state = StateDefunct
			return err
		}
		cs.authInfo = &authInfo
		cs.state = StateReady
		return cs.sendResponse(messages.SuccessMessage{
			Metadata: map[string]any{},
		})

	case messages.LogoffMessage:
		cs.authInfo = nil
		return cs.sendResponse(messages.SuccessMessage{
			Metadata: map[string]any{},
		})

	default:
		return cs.handleFailure(NewProtocolError(fmt.Sprintf("expected LOGON message in AUTHENTICATION state, got tag 0x%02X", msg.Tag())))
	}
}

func (cs *ConnectionSession) handleStateReady(ctx context.Context, msg messages.Message) error {
	switch m := msg.(type) {
	case messages.RunMessage:
		return cs.handleRunAutoCommit(ctx, m)

	case messages.BeginMessage:
		return cs.handleBegin(ctx, m)

	case messages.RouteMessage:
		return cs.handleRoute(ctx, m)

	case messages.TelemetryMessage:
		return cs.sendResponse(messages.SuccessMessage{Metadata: map[string]any{}})

	case messages.LogoffMessage:
		if cs.dbSession != nil {
			_ = cs.dbSession.Close(ctx)
			cs.dbSession = nil
		}
		cs.authInfo = nil
		cs.state = StateAuthentication
		return cs.sendResponse(messages.SuccessMessage{Metadata: map[string]any{}})

	default:
		return cs.handleFailure(NewProtocolError(fmt.Sprintf("invalid message 0x%02X in READY state", msg.Tag())))
	}
}

func (cs *ConnectionSession) handleStateStreaming(ctx context.Context, msg messages.Message) error {
	switch m := msg.(type) {
	case messages.PullMessage:
		return cs.handlePull(ctx, m.N(), false)

	case messages.DiscardMessage:
		return cs.handleDiscard(ctx, m.N(), false)

	default:
		return cs.handleFailure(NewProtocolError(fmt.Sprintf("invalid message 0x%02X in STREAMING state", msg.Tag())))
	}
}

func (cs *ConnectionSession) handleStateTxReady(ctx context.Context, msg messages.Message) error {
	switch m := msg.(type) {
	case messages.RunMessage:
		return cs.handleRunInTx(ctx, m)

	case messages.CommitMessage:
		return cs.handleCommit(ctx)

	case messages.RollbackMessage:
		return cs.handleRollback(ctx)

	case messages.TelemetryMessage:
		return cs.sendResponse(messages.SuccessMessage{Metadata: map[string]any{}})

	default:
		return cs.handleFailure(NewProtocolError(fmt.Sprintf("invalid message 0x%02X in TX_READY state", msg.Tag())))
	}
}

func (cs *ConnectionSession) handleStateTxStreaming(ctx context.Context, msg messages.Message) error {
	switch m := msg.(type) {
	case messages.PullMessage:
		return cs.handlePull(ctx, m.N(), true)

	case messages.DiscardMessage:
		return cs.handleDiscard(ctx, m.N(), true)

	default:
		return cs.handleFailure(NewProtocolError(fmt.Sprintf("invalid message 0x%02X in TX_STREAMING state", msg.Tag())))
	}
}

func (cs *ConnectionSession) ensureDbSession(ctx context.Context, extra map[string]any) error {
	if cs.dbSession != nil {
		return nil
	}
	dbName := ""
	if d, ok := extra["db"].(string); ok {
		dbName = d
	}
	mode := "WRITE"
	if m, ok := extra["mode"].(string); ok {
		mode = m
	}
	var bms []any
	if b, ok := extra["bookmarks"].([]any); ok {
		bms = b
	}
	impUser := ""
	if u, ok := extra["imp_user"].(string); ok {
		impUser = u
	}

	authInfo := AuthInfo{Principal: "anonymous"}
	if cs.authInfo != nil {
		authInfo = *cs.authInfo
	}

	sess, err := cs.db.NewSession(ctx, SessionConfig{
		Database:         dbName,
		AccessMode:       mode,
		Bookmarks:        bms,
		ImpersonatedUser: impUser,
		Auth:             authInfo,
	})
	if err != nil {
		return err
	}
	cs.dbSession = sess
	return nil
}

func (cs *ConnectionSession) handleRunAutoCommit(ctx context.Context, m messages.RunMessage) error {
	if err := cs.ensureDbSession(ctx, m.Extra); err != nil {
		return cs.handleFailure(err)
	}

	start := time.Now()
	stream, err := cs.dbSession.Run(ctx, m.Query, m.Parameters, m.Extra)
	if err != nil {
		return cs.handleFailure(err)
	}

	cs.currentStream = stream
	cs.state = StateStreaming

	fields := stream.Fields()
	fieldsAny := make([]any, len(fields))
	for i, f := range fields {
		fieldsAny[i] = f
	}

	meta := map[string]any{
		"fields":  fieldsAny,
		"t_first": time.Since(start).Milliseconds(),
	}
	if qid, ok := m.Extra["qid"].(int64); ok {
		meta["qid"] = qid
	}

	return cs.sendResponse(messages.SuccessMessage{Metadata: meta})
}

func (cs *ConnectionSession) handleRunInTx(ctx context.Context, m messages.RunMessage) error {
	if cs.currentTx == nil {
		return cs.handleFailure(NewBoltError(CodeTransactionError, "no active transaction"))
	}

	start := time.Now()
	stream, err := cs.currentTx.Run(ctx, m.Query, m.Parameters, m.Extra)
	if err != nil {
		return cs.handleFailure(err)
	}

	cs.currentStream = stream
	cs.state = StateTxStreaming

	fields := stream.Fields()
	fieldsAny := make([]any, len(fields))
	for i, f := range fields {
		fieldsAny[i] = f
	}

	meta := map[string]any{
		"fields":  fieldsAny,
		"t_first": time.Since(start).Milliseconds(),
	}
	if qid, ok := m.Extra["qid"].(int64); ok {
		meta["qid"] = qid
	}

	return cs.sendResponse(messages.SuccessMessage{Metadata: meta})
}

func (cs *ConnectionSession) handleBegin(ctx context.Context, m messages.BeginMessage) error {
	if err := cs.ensureDbSession(ctx, m.Extra); err != nil {
		return cs.handleFailure(err)
	}

	tx, err := cs.dbSession.BeginTransaction(ctx, m.Extra)
	if err != nil {
		return cs.handleFailure(err)
	}

	cs.currentTx = tx
	cs.state = StateTxReady

	return cs.sendResponse(messages.SuccessMessage{Metadata: map[string]any{}})
}

func (cs *ConnectionSession) handleCommit(ctx context.Context) error {
	if cs.currentTx == nil {
		return cs.handleFailure(NewBoltError(CodeTransactionError, "no active transaction"))
	}

	if err := cs.currentTx.Commit(ctx); err != nil {
		cs.currentTx = nil
		return cs.handleFailure(err)
	}

	cs.currentTx = nil
	cs.state = StateReady

	return cs.sendResponse(messages.SuccessMessage{
		Metadata: map[string]any{},
	})
}

func (cs *ConnectionSession) handleRollback(ctx context.Context) error {
	if cs.currentTx == nil {
		return cs.handleFailure(NewBoltError(CodeTransactionError, "no active transaction"))
	}

	if err := cs.currentTx.Rollback(ctx); err != nil {
		cs.currentTx = nil
		return cs.handleFailure(err)
	}

	cs.currentTx = nil
	cs.state = StateReady

	return cs.sendResponse(messages.SuccessMessage{Metadata: map[string]any{}})
}

func (cs *ConnectionSession) handlePull(ctx context.Context, n int64, inTx bool) error {
	if cs.currentStream == nil {
		return cs.handleFailure(NewProtocolError("no active result stream to pull from"))
	}

	var count int64
	for n < 0 || count < n {
		record, hasMore, err := cs.currentStream.Next(ctx)
		if err != nil {
			return cs.handleFailure(err)
		}
		if !hasMore {
			// Stream consumed completely
			summary, err := cs.currentStream.Consume(ctx)
			if err != nil {
				return cs.handleFailure(err)
			}
			cs.currentStream = nil
			if inTx {
				cs.state = StateTxReady
			} else {
				cs.state = StateReady
			}

			if summary == nil {
				summary = make(map[string]any)
			}
			summary["has_more"] = false
			return cs.sendResponse(messages.SuccessMessage{Metadata: summary})
		}

		if err := cs.sendResponse(messages.RecordMessage{Fields: record}); err != nil {
			return err
		}
		count++
	}

	// Partial batch returned, more records remaining
	return cs.sendResponse(messages.SuccessMessage{
		Metadata: map[string]any{"has_more": true},
	})
}

func (cs *ConnectionSession) handleDiscard(ctx context.Context, n int64, inTx bool) error {
	if cs.currentStream == nil {
		return cs.handleFailure(NewProtocolError("no active result stream to discard"))
	}

	if n < 0 {
		// Discard all remaining
		summary, err := cs.currentStream.Consume(ctx)
		if err != nil {
			return cs.handleFailure(err)
		}
		cs.currentStream = nil
		if inTx {
			cs.state = StateTxReady
		} else {
			cs.state = StateReady
		}
		if summary == nil {
			summary = make(map[string]any)
		}
		summary["has_more"] = false
		return cs.sendResponse(messages.SuccessMessage{Metadata: summary})
	}

	var count int64
	for count < n {
		_, hasMore, err := cs.currentStream.Next(ctx)
		if err != nil {
			return cs.handleFailure(err)
		}
		if !hasMore {
			summary, err := cs.currentStream.Consume(ctx)
			if err != nil {
				return cs.handleFailure(err)
			}
			cs.currentStream = nil
			if inTx {
				cs.state = StateTxReady
			} else {
				cs.state = StateReady
			}
			if summary == nil {
				summary = make(map[string]any)
			}
			summary["has_more"] = false
			return cs.sendResponse(messages.SuccessMessage{Metadata: summary})
		}
		count++
	}

	return cs.sendResponse(messages.SuccessMessage{
		Metadata: map[string]any{"has_more": true},
	})
}

func (cs *ConnectionSession) handleRoute(ctx context.Context, m messages.RouteMessage) error {
	dbName := ""
	if d, ok := m.Extra["db"].(string); ok {
		dbName = d
	}

	if rh, ok := cs.db.(RoutingHandler); ok {
		table, err := rh.GetRoutingTable(ctx, m.Context, m.Bookmarks, dbName)
		if err != nil {
			return cs.handleFailure(err)
		}
		return cs.sendResponse(messages.SuccessMessage{Metadata: map[string]any{"rt": table}})
	}

	// Default single-server routing table
	// TTL in seconds, routers, readers, writers
	localAddr := cs.conn.LocalAddr().String()
	defaultRT := map[string]any{
		"ttl": int64(300),
		"servers": []any{
			map[string]any{
				"role":      "ROUTE",
				"addresses": []any{localAddr},
			},
			map[string]any{
				"role":      "READ",
				"addresses": []any{localAddr},
			},
			map[string]any{
				"role":      "WRITE",
				"addresses": []any{localAddr},
			},
		},
	}
	return cs.sendResponse(messages.SuccessMessage{Metadata: map[string]any{"rt": defaultRT}})
}

func (cs *ConnectionSession) handleReset(ctx context.Context) error {
	if cs.currentStream != nil {
		_, _ = cs.currentStream.Consume(ctx)
		cs.currentStream = nil
	}
	if cs.currentTx != nil {
		_ = cs.currentTx.Rollback(ctx)
		cs.currentTx = nil
	}

	if cs.authInfo != nil {
		cs.state = StateReady
	} else {
		cs.state = StateAuthentication
	}

	return cs.sendResponse(messages.SuccessMessage{Metadata: map[string]any{}})
}

func (cs *ConnectionSession) handleFailure(err error) error {
	cs.state = StateFailed

	var boltErr *BoltError
	if errors.As(err, &boltErr) {
		return cs.sendResponse(messages.NewFailureMessage(boltErr.Code, boltErr.Message))
	}

	return cs.sendResponse(messages.NewFailureMessage(CodeGeneralDatabaseErr, err.Error()))
}

func (cs *ConnectionSession) sendResponse(msg messages.Message) error {
	st := msg.ToStructure()
	if err := cs.enc.Encode(st); err != nil {
		return fmt.Errorf("failed to encode response: %w", err)
	}
	if err := cs.writer.FlushMessage(); err != nil {
		return fmt.Errorf("failed to flush response message: %w", err)
	}
	return nil
}

// Close terminates the connection and cleans up all session resources.
func (cs *ConnectionSession) Close() error {
	cs.mu.Lock()
	defer cs.mu.Unlock()

	if cs.closed {
		return nil
	}
	cs.closed = true
	cs.state = StateDefunct

	if cs.currentTx != nil {
		_ = cs.currentTx.Rollback(context.Background())
		cs.currentTx = nil
	}
	if cs.dbSession != nil {
		_ = cs.dbSession.Close(context.Background())
		cs.dbSession = nil
	}
	return cs.conn.Close()
}
