package bolt

import (
	"context"
)

// AuthInfo holds the authentication metadata of an authenticated connection.
type AuthInfo struct {
	Principal string
	Roles     []string
	Extra     map[string]any
}

// Authenticator provides authentication handling for Bolt connections.
type Authenticator interface {
	Authenticate(ctx context.Context, auth map[string]any) (AuthInfo, error)
}

// AuthenticatorFunc is an adapter to allow the use of ordinary functions as Authenticator.
type AuthenticatorFunc func(ctx context.Context, auth map[string]any) (AuthInfo, error)

func (f AuthenticatorFunc) Authenticate(ctx context.Context, auth map[string]any) (AuthInfo, error) {
	return f(ctx, auth)
}

// NoAuthAuthenticator accepts all connections without credentials.
var NoAuthAuthenticator = AuthenticatorFunc(func(ctx context.Context, auth map[string]any) (AuthInfo, error) {
	principal := "anonymous"
	if p, ok := auth["principal"].(string); ok && p != "" {
		principal = p
	}
	return AuthInfo{Principal: principal}, nil
})

// SessionConfig contains options passed when creating a new database session.
type SessionConfig struct {
	Database         string
	AccessMode       string // "READ" or "WRITE"
	Bookmarks        []any
	ImpersonatedUser string
	Auth             AuthInfo
}

// ResultStream represents the stream of records produced by executing a query.
type ResultStream interface {
	// Fields returns the column names/field keys for the records in the stream.
	Fields() []string

	// Next returns the next record's field values.
	// If no more records are available, hasMore will be false and record will be nil.
	Next(ctx context.Context) (record []any, hasMore bool, err error)

	// Consume discards any remaining records and returns execution summary metadata (e.g. stats, type, counters).
	Consume(ctx context.Context) (map[string]any, error)
}

// Transaction represents an explicit database transaction.
type Transaction interface {
	// Run executes a query within the transaction.
	Run(ctx context.Context, query string, params map[string]any, meta map[string]any) (ResultStream, error)

	// Commit commits the transaction.
	Commit(ctx context.Context) error

	// Rollback rolls back the transaction.
	Rollback(ctx context.Context) error
}

// Session represents a logical database session.
type Session interface {
	// Run executes an auto-commit query in the session.
	Run(ctx context.Context, query string, params map[string]any, meta map[string]any) (ResultStream, error)

	// BeginTransaction begins an explicit transaction.
	BeginTransaction(ctx context.Context, meta map[string]any) (Transaction, error)

	// Close closes the session and releases associated resources.
	Close(ctx context.Context) error
}

// Database represents the graph database engine backend.
type Database interface {
	// NewSession creates a new database session.
	NewSession(ctx context.Context, config SessionConfig) (Session, error)
}

// DatabaseFunc is an adapter for simple single-handler query execution.
type DatabaseFunc func(ctx context.Context, query string, params map[string]any) (fields []string, records [][]any, summary map[string]any, err error)

type simpleSession struct {
	fn DatabaseFunc
}

func (s *simpleSession) Run(ctx context.Context, query string, params map[string]any, meta map[string]any) (ResultStream, error) {
	fields, records, summary, err := s.fn(ctx, query, params)
	if err != nil {
		return nil, err
	}
	return &SliceResultStream{
		FieldNames: fields,
		Records:    records,
		SummaryMap: summary,
	}, nil
}

func (s *simpleSession) BeginTransaction(ctx context.Context, meta map[string]any) (Transaction, error) {
	return &simpleTransaction{s: s}, nil
}

func (s *simpleSession) Close(ctx context.Context) error {
	return nil
}

type simpleTransaction struct {
	s *simpleSession
}

func (t *simpleTransaction) Run(ctx context.Context, query string, params map[string]any, meta map[string]any) (ResultStream, error) {
	return t.s.Run(ctx, query, params, meta)
}

func (t *simpleTransaction) Commit(ctx context.Context) error {
	return nil
}

func (t *simpleTransaction) Rollback(ctx context.Context) error {
	return nil
}

// NewSimpleDatabase creates a Database implementation from a simple handler function.
func NewSimpleDatabase(fn DatabaseFunc) Database {
	return &simpleDatabase{fn: fn}
}

type simpleDatabase struct {
	fn DatabaseFunc
}

func (d *simpleDatabase) NewSession(ctx context.Context, config SessionConfig) (Session, error) {
	return &simpleSession{fn: d.fn}, nil
}

// SliceResultStream is an in-memory implementation of ResultStream for slices of records.
type SliceResultStream struct {
	FieldNames []string
	Records    [][]any
	SummaryMap map[string]any
	idx        int
}

func (s *SliceResultStream) Fields() []string {
	return s.FieldNames
}

func (s *SliceResultStream) Next(ctx context.Context) ([]any, bool, error) {
	if s.idx >= len(s.Records) {
		return nil, false, nil
	}
	rec := s.Records[s.idx]
	s.idx++
	return rec, true, nil
}

func (s *SliceResultStream) Consume(ctx context.Context) (map[string]any, error) {
	s.idx = len(s.Records)
	if s.SummaryMap == nil {
		return map[string]any{}, nil
	}
	return s.SummaryMap, nil
}

// RoutingHandler is an optional interface for databases that support cluster routing.
type RoutingHandler interface {
	GetRoutingTable(ctx context.Context, routingContext map[string]any, bookmarks []any, db string) (map[string]any, error)
}
