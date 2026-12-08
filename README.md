# bolt-server

`bolt-server` is a Go library for graph databases that communicate with clients (such as Neo4j official drivers and Cypher/GQL tools) using the **Bolt Protocol** (latest version Bolt 5.x / 5.8).

## Features

- **Latest Bolt Protocol Support**: Supports Bolt 5.8 down through Bolt 5.0, classic handshake negotiation, and Manifest v1 handshake.
- **PackStream v1**: High-performance PackStream serialization and deserialization for primitives, lists, maps, and rich graph structures.
- **Rich Graph Data Types**: Native Bolt structure representation for `Node`, `Relationship`, `UnboundRelationship`, `Path`, `Point2D`, `Point3D`, `Date`, `Time`, `LocalTime`, `DateTime`, `DateTimeZoneID`, `LocalDateTime`, and `Duration`.
- **Bolt Chunk Framing**: ChunkReader / ChunkWriter supporting pipelined requests, streaming pagination, and boundary markers.
- **Connection State Machine**: Complete Bolt state machine managing `CONNECTED`, `AUTHENTICATION`, `READY`, `STREAMING`, `TX_READY`, `TX_STREAMING`, `FAILED`, and `DEFUNCT` states with `IGNORED` and `RESET` recovery.
- **Extensible Database & Authentication Backend**: Clean Go interfaces for sessions, transactions, query runners, record streams, and authenticators.
- **Pipelining & Streaming Pagination**: Seamless `PULL` / `DISCARD` batch streaming and pipelined client message handling.
- **TLS & Graceful Shutdown**: Standard Go `net.Listener`, TLS encryption support, and `Shutdown(ctx)` with context cancellation.

## Architecture & Interfaces

### 1. Database Backend (`bolt.Database`)

Graph databases implement the `Database` interface to service query execution and session lifecycles:

```go
type Database interface {
    NewSession(ctx context.Context, config SessionConfig) (Session, error)
}

type Session interface {
    Run(ctx context.Context, query string, params map[string]any, meta map[string]any) (ResultStream, error)
    BeginTransaction(ctx context.Context, meta map[string]any) (Transaction, error)
    Close(ctx context.Context) error
}

type Transaction interface {
    Run(ctx context.Context, query string, params map[string]any, meta map[string]any) (ResultStream, error)
    Commit(ctx context.Context) error
    Rollback(ctx context.Context) error
}

type ResultStream interface {
    Fields() []string
    Next(ctx context.Context) (record []any, hasMore bool, err error)
    Consume(ctx context.Context) (summary map[string]any, err error)
}
```

### 2. Authentication (`bolt.Authenticator`)

Custom authentication handlers can be configured on the server:

```go
type Authenticator interface {
    Authenticate(ctx context.Context, auth map[string]any) (AuthInfo, error)
}
```

## Quick Start Example

```go
package main

import (
	"context"
	"log"

	"github.com/mburbidg/bolt-server"
	"github.com/mburbidg/bolt-server/types"
)

func main() {
	// Create a simple query execution database
	db := bolt.NewSimpleDatabase(func(ctx context.Context, query string, params map[string]any) ([]string, [][]any, map[string]any, error) {
		// Example: Return a node
		node := types.Node{
			ID:        1,
			Labels:    []string{"Person"},
			Props:     map[string]any{"name": "Alice"},
			ElementID: "4:node:1",
		}

		fields := []string{"n"}
		records := [][]any{{node}}
		summary := map[string]any{"type": "r"}

		return fields, records, summary, nil
	})

	// Create and start the Bolt server
	server := bolt.NewServer(
		db,
		bolt.WithServerAgent("MyGraphDB/1.0"),
		bolt.WithAuthenticator(bolt.NoAuthAuthenticator),
	)

	log.Println("Bolt server listening on :7687...")
	if err := server.ListenAndServe(":7687"); err != nil {
		log.Fatalf("Server failed: %v", err)
	}
}
```

## Running Tests

To run the full test suite including race condition checks:

```bash
go test -race -v ./...
```
