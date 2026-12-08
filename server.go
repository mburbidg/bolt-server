package bolt

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mburbidg/bolt-server/handshake"
)

var (
	ErrServerClosed = errors.New("bolt server closed")
)

// Option is a function that configures a Server.
type Option func(*Server)

// WithAuthenticator sets the authenticator for the server.
func WithAuthenticator(auth Authenticator) Option {
	return func(s *Server) {
		s.authenticator = auth
	}
}

// WithServerAgent sets the server agent string returned in HELLO SUCCESS.
func WithServerAgent(agent string) Option {
	return func(s *Server) {
		s.serverAgent = agent
	}
}

// WithSupportedVersions sets the supported Bolt protocol versions.
func WithSupportedVersions(versions []handshake.Version) Option {
	return func(s *Server) {
		s.supportedVersions = versions
	}
}

// WithCapabilities sets the manifest capability bits offered during handshake.
func WithCapabilities(caps uint64) Option {
	return func(s *Server) {
		s.capabilities = caps
	}
}

// WithTLSConfig sets TLS configuration for encrypted connections.
func WithTLSConfig(tlsConfig *tls.Config) Option {
	return func(s *Server) {
		s.tlsConfig = tlsConfig
	}
}

// Server is a Bolt protocol server.
type Server struct {
	db                Database
	authenticator     Authenticator
	serverAgent       string
	supportedVersions []handshake.Version
	capabilities      uint64
	tlsConfig         *tls.Config

	listener    net.Listener
	mu          sync.Mutex
	activeConns map[*ConnectionSession]struct{}
	closed      atomic.Bool
	connSeq     atomic.Uint64
	doneChan    chan struct{}
}

// NewServer creates a new Bolt server for the given database backend.
func NewServer(db Database, opts ...Option) *Server {
	s := &Server{
		db:                db,
		authenticator:     NoAuthAuthenticator,
		serverAgent:       "BoltServer/1.0",
		supportedVersions: handshake.DefaultSupportedVersions(),
		activeConns:       make(map[*ConnectionSession]struct{}),
		doneChan:          make(chan struct{}),
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// ListenAndServe listens on the given TCP address and serves incoming Bolt client connections.
func (s *Server) ListenAndServe(addr string) error {
	var l net.Listener
	var err error

	if s.tlsConfig != nil {
		l, err = tls.Listen("tcp", addr, s.tlsConfig)
	} else {
		l, err = net.Listen("tcp", addr)
	}
	if err != nil {
		return err
	}
	return s.Serve(l)
}

// Serve accepts incoming connections on listener l and serves them.
func (s *Server) Serve(l net.Listener) error {
	s.mu.Lock()
	if s.closed.Load() {
		s.mu.Unlock()
		_ = l.Close()
		return ErrServerClosed
	}
	s.listener = l
	s.mu.Unlock()

	defer func() {
		_ = l.Close()
		close(s.doneChan)
	}()

	for {
		conn, err := l.Accept()
		if err != nil {
			if s.closed.Load() {
				return ErrServerClosed
			}
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				continue
			}
			return err
		}

		go s.handleConnection(conn)
	}
}

func (s *Server) handleConnection(conn net.Conn) {
	connID := fmt.Sprintf("bolt-%d", s.connSeq.Add(1))

	// 1. Negotiate Handshake
	selectedVer, _, err := handshake.NegotiateHandshake(conn, s.supportedVersions, s.capabilities)
	if err != nil {
		_ = conn.Close()
		return
	}

	// 2. Initialize Connection Session
	session := NewConnectionSession(
		conn,
		s.db,
		s.authenticator,
		selectedVer,
		s.serverAgent,
		connID,
	)

	s.trackSession(session, true)
	defer s.trackSession(session, false)

	_ = session.Serve(context.Background())
}

func (s *Server) trackSession(cs *ConnectionSession, add bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if add {
		s.activeConns[cs] = struct{}{}
	} else {
		delete(s.activeConns, cs)
	}
}

// Close immediately closes the listener and all active client connections.
func (s *Server) Close() error {
	s.closed.Store(true)
	s.mu.Lock()
	var err error
	if s.listener != nil {
		err = s.listener.Close()
	}
	for cs := range s.activeConns {
		_ = cs.Close()
	}
	s.mu.Unlock()
	return err
}

// Shutdown gracefully stops the server, closing the listener and waiting for active sessions to finish,
// or closing them when ctx expires.
func (s *Server) Shutdown(ctx context.Context) error {
	s.closed.Store(true)

	s.mu.Lock()
	if s.listener != nil {
		_ = s.listener.Close()
	}
	conns := make([]*ConnectionSession, 0, len(s.activeConns))
	for cs := range s.activeConns {
		conns = append(conns, cs)
	}
	s.mu.Unlock()

	// Wait for connections or context timeout
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()

	for {
		s.mu.Lock()
		activeCount := len(s.activeConns)
		s.mu.Unlock()

		if activeCount == 0 {
			return nil
		}

		select {
		case <-ctx.Done():
			// Context expired: force close remaining connections
			for _, cs := range conns {
				_ = cs.Close()
			}
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
