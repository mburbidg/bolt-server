package bolt_test

import (
	"context"
	"errors"
	"net"
	"testing"

	bolt "github.com/mburbidg/bolt-server"
	"github.com/mburbidg/bolt-server/types"
	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
)

// mockDatabase is a configurable mock implementation of bolt.Database for driver tests.
type mockDatabase struct {
	onNewSession func(ctx context.Context, config bolt.SessionConfig) (bolt.Session, error)
	onRun        func(ctx context.Context, query string, params map[string]any, meta map[string]any) (bolt.ResultStream, error)
	onBeginTx    func(ctx context.Context, meta map[string]any) (bolt.Transaction, error)
	onCommitTx   func(ctx context.Context) error
	onRollbackTx func(ctx context.Context) error
}

func (m *mockDatabase) NewSession(ctx context.Context, config bolt.SessionConfig) (bolt.Session, error) {
	if m.onNewSession != nil {
		return m.onNewSession(ctx, config)
	}
	return &mockSession{db: m}, nil
}

type mockSession struct {
	db *mockDatabase
}

func (s *mockSession) Run(ctx context.Context, query string, params map[string]any, meta map[string]any) (bolt.ResultStream, error) {
	if s.db.onRun != nil {
		return s.db.onRun(ctx, query, params, meta)
	}
	return &bolt.SliceResultStream{}, nil
}

func (s *mockSession) BeginTransaction(ctx context.Context, meta map[string]any) (bolt.Transaction, error) {
	if s.db.onBeginTx != nil {
		return s.db.onBeginTx(ctx, meta)
	}
	return &mockTransaction{db: s.db}, nil
}

func (s *mockSession) Close(ctx context.Context) error {
	return nil
}

type mockTransaction struct {
	db *mockDatabase
}

func (t *mockTransaction) Run(ctx context.Context, query string, params map[string]any, meta map[string]any) (bolt.ResultStream, error) {
	if t.db.onRun != nil {
		return t.db.onRun(ctx, query, params, meta)
	}
	return &bolt.SliceResultStream{}, nil
}

func (t *mockTransaction) Commit(ctx context.Context) error {
	if t.db.onCommitTx != nil {
		return t.db.onCommitTx(ctx)
	}
	return nil
}

func (t *mockTransaction) Rollback(ctx context.Context) error {
	if t.db.onRollbackTx != nil {
		return t.db.onRollbackTx(ctx)
	}
	return nil
}

func startServer(t *testing.T, db bolt.Database, opts ...bolt.Option) (*bolt.Server, string) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen on local port: %v", err)
	}
	addr := l.Addr().String()

	allOpts := append([]bolt.Option{
		bolt.WithServerAgent("MockNeo4j/5.26"),
	}, opts...)

	srv := bolt.NewServer(db, allOpts...)
	go func() {
		_ = srv.Serve(l)
	}()

	t.Cleanup(func() {
		_ = srv.Close()
	})

	return srv, addr
}

func TestNeo4jDriver_AutoCommitQuery(t *testing.T) {
	ctx := t.Context()

	var receivedQuery string
	var receivedParams map[string]any

	db := bolt.NewSimpleDatabase(func(ctx context.Context, query string, params map[string]any) ([]string, [][]any, map[string]any, error) {
		receivedQuery = query
		receivedParams = params
		fields := []string{"name", "age", "active"}
		records := [][]any{
			{"Alice", int64(30), true},
			{"Bob", int64(25), false},
		}
		summary := map[string]any{
			"type": "r",
		}
		return fields, records, summary, nil
	})

	_, addr := startServer(t, db)

	driver, err := neo4j.NewDriverWithContext("bolt://"+addr, neo4j.NoAuth())
	if err != nil {
		t.Fatalf("failed to create neo4j driver: %v", err)
	}
	defer driver.Close(ctx)

	if err := driver.VerifyConnectivity(ctx); err != nil {
		t.Fatalf("driver failed connectivity verification: %v", err)
	}

	session := driver.NewSession(ctx, neo4j.SessionConfig{AccessMode: neo4j.AccessModeRead})
	defer session.Close(ctx)

	result, err := session.Run(ctx, "MATCH (n:Person) WHERE n.city = $city RETURN n.name AS name, n.age AS age, n.active AS active", map[string]any{
		"city": "London",
	})
	if err != nil {
		t.Fatalf("failed to run query via neo4j driver: %v", err)
	}

	records, err := result.Collect(ctx)
	if err != nil {
		t.Fatalf("failed to collect records: %v", err)
	}

	if len(records) != 2 {
		t.Fatalf("expected 2 records, got %d", len(records))
	}

	if receivedQuery != "MATCH (n:Person) WHERE n.city = $city RETURN n.name AS name, n.age AS age, n.active AS active" {
		t.Errorf("unexpected query on server: %q", receivedQuery)
	}
	if receivedParams["city"] != "London" {
		t.Errorf("expected param city=London, got %v", receivedParams["city"])
	}

	rec0 := records[0]
	name0, _ := rec0.Get("name")
	age0, _ := rec0.Get("age")
	active0, _ := rec0.Get("active")

	if name0 != "Alice" || age0 != int64(30) || active0 != true {
		t.Errorf("unexpected record 0 values: name=%v, age=%v, active=%v", name0, age0, active0)
	}

	rec1 := records[1]
	name1, _ := rec1.Get("name")
	age1, _ := rec1.Get("age")
	active1, _ := rec1.Get("active")

	if name1 != "Bob" || age1 != int64(25) || active1 != false {
		t.Errorf("unexpected record 1 values: name=%v, age=%v, active=%v", name1, age1, active1)
	}
}

func TestNeo4jDriver_ExplicitTransaction_Commit(t *testing.T) {
	ctx := t.Context()

	var beginCalled, runCalled, commitCalled, rollbackCalled bool
	var capturedQuery string

	mockDB := &mockDatabase{
		onBeginTx: func(ctx context.Context, meta map[string]any) (bolt.Transaction, error) {
			beginCalled = true
			return &mockTransaction{
				db: &mockDatabase{
					onRun: func(ctx context.Context, query string, params map[string]any, meta map[string]any) (bolt.ResultStream, error) {
						runCalled = true
						capturedQuery = query
						return &bolt.SliceResultStream{
							FieldNames: []string{"created"},
							Records:    [][]any{{int64(1)}},
						}, nil
					},
					onCommitTx: func(ctx context.Context) error {
						commitCalled = true
						return nil
					},
					onRollbackTx: func(ctx context.Context) error {
						rollbackCalled = true
						return nil
					},
				},
			}, nil
		},
	}

	_, addr := startServer(t, mockDB)

	driver, err := neo4j.NewDriverWithContext("bolt://"+addr, neo4j.NoAuth())
	if err != nil {
		t.Fatalf("failed to create driver: %v", err)
	}
	defer driver.Close(ctx)

	session := driver.NewSession(ctx, neo4j.SessionConfig{AccessMode: neo4j.AccessModeWrite})
	defer session.Close(ctx)

	tx, err := session.BeginTransaction(ctx)
	if err != nil {
		t.Fatalf("failed to begin transaction: %v", err)
	}

	res, err := tx.Run(ctx, "CREATE (p:Product {id: $id}) RETURN count(p) AS created", map[string]any{"id": "prod-123"})
	if err != nil {
		t.Fatalf("failed to run in transaction: %v", err)
	}

	records, err := res.Collect(ctx)
	if err != nil {
		t.Fatalf("failed to collect from tx: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(records))
	}

	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("failed to commit transaction: %v", err)
	}

	if !beginCalled {
		t.Error("expected BeginTransaction to be called on server")
	}
	if !runCalled {
		t.Error("expected Run to be called on transaction")
	}
	if capturedQuery != "CREATE (p:Product {id: $id}) RETURN count(p) AS created" {
		t.Errorf("unexpected query in transaction: %s", capturedQuery)
	}
	if !commitCalled {
		t.Error("expected Commit to be called on transaction")
	}
	if rollbackCalled {
		t.Error("rollback was unexpectedly called")
	}
}

func TestNeo4jDriver_ExplicitTransaction_Rollback(t *testing.T) {
	ctx := t.Context()

	var beginCalled, rollbackCalled, commitCalled bool

	mockDB := &mockDatabase{
		onBeginTx: func(ctx context.Context, meta map[string]any) (bolt.Transaction, error) {
			beginCalled = true
			return &mockTransaction{
				db: &mockDatabase{
					onRun: func(ctx context.Context, query string, params map[string]any, meta map[string]any) (bolt.ResultStream, error) {
						return &bolt.SliceResultStream{
							FieldNames: []string{"id"},
							Records:    [][]any{{"temp-1"}},
						}, nil
					},
					onCommitTx: func(ctx context.Context) error {
						commitCalled = true
						return nil
					},
					onRollbackTx: func(ctx context.Context) error {
						rollbackCalled = true
						return nil
					},
				},
			}, nil
		},
	}

	_, addr := startServer(t, mockDB)

	driver, err := neo4j.NewDriverWithContext("bolt://"+addr, neo4j.NoAuth())
	if err != nil {
		t.Fatalf("failed to create driver: %v", err)
	}
	defer driver.Close(ctx)

	session := driver.NewSession(ctx, neo4j.SessionConfig{AccessMode: neo4j.AccessModeWrite})
	defer session.Close(ctx)

	tx, err := session.BeginTransaction(ctx)
	if err != nil {
		t.Fatalf("failed to begin transaction: %v", err)
	}

	res, err := tx.Run(ctx, "CREATE (p:Temp) RETURN p.id AS id", nil)
	if err != nil {
		t.Fatalf("failed to run in transaction: %v", err)
	}
	_, _ = res.Collect(ctx)

	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("failed to rollback transaction: %v", err)
	}

	if !beginCalled {
		t.Error("expected BeginTransaction to be called")
	}
	if !rollbackCalled {
		t.Error("expected Rollback to be called")
	}
	if commitCalled {
		t.Error("commit should not have been called on rollback")
	}
}

func TestNeo4jDriver_ManagedTransactions(t *testing.T) {
	ctx := t.Context()

	db := bolt.NewSimpleDatabase(func(ctx context.Context, query string, params map[string]any) ([]string, [][]any, map[string]any, error) {
		if query == "READ QUERY" {
			return []string{"value"}, [][]any{{"read_result"}}, nil, nil
		}
		if query == "WRITE QUERY" {
			return []string{"updated"}, [][]any{{int64(42)}}, nil, nil
		}
		return nil, nil, nil, errors.New("unknown query")
	})

	_, addr := startServer(t, db)

	driver, err := neo4j.NewDriverWithContext("bolt://"+addr, neo4j.NoAuth())
	if err != nil {
		t.Fatalf("failed to create driver: %v", err)
	}
	defer driver.Close(ctx)

	session := driver.NewSession(ctx, neo4j.SessionConfig{})
	defer session.Close(ctx)

	// 1. ExecuteRead
	readResult, err := session.ExecuteRead(ctx, func(tx neo4j.ManagedTransaction) (any, error) {
		res, err := tx.Run(ctx, "READ QUERY", nil)
		if err != nil {
			return nil, err
		}
		rec, err := res.Single(ctx)
		if err != nil {
			return nil, err
		}
		val, _ := rec.Get("value")
		return val, nil
	})
	if err != nil {
		t.Fatalf("ExecuteRead failed: %v", err)
	}
	if readResult != "read_result" {
		t.Errorf("expected read_result, got %v", readResult)
	}

	// 2. ExecuteWrite
	writeResult, err := session.ExecuteWrite(ctx, func(tx neo4j.ManagedTransaction) (any, error) {
		res, err := tx.Run(ctx, "WRITE QUERY", nil)
		if err != nil {
			return nil, err
		}
		rec, err := res.Single(ctx)
		if err != nil {
			return nil, err
		}
		val, _ := rec.Get("updated")
		return val, nil
	})
	if err != nil {
		t.Fatalf("ExecuteWrite failed: %v", err)
	}
	if writeResult != int64(42) {
		t.Errorf("expected updated 42, got %v", writeResult)
	}
}

func TestNeo4jDriver_Authentication(t *testing.T) {
	ctx := t.Context()

	auth := bolt.AuthenticatorFunc(func(ctx context.Context, auth map[string]any) (bolt.AuthInfo, error) {
		principal, _ := auth["principal"].(string)
		credentials, _ := auth["credentials"].(string)
		if principal == "admin" && credentials == "supersecret" {
			return bolt.AuthInfo{
				Principal: principal,
				Roles:     []string{"admin"},
			}, nil
		}
		return bolt.AuthInfo{}, errors.New("invalid credentials")
	})

	db := bolt.NewSimpleDatabase(func(ctx context.Context, query string, params map[string]any) ([]string, [][]any, map[string]any, error) {
		return []string{"status"}, [][]any{{"authenticated"}}, nil, nil
	})

	_, addr := startServer(t, db, bolt.WithAuthenticator(auth))

	// 1. Success with correct credentials
	validDriver, err := neo4j.NewDriverWithContext("bolt://"+addr, neo4j.BasicAuth("admin", "supersecret", ""))
	if err != nil {
		t.Fatalf("failed to create valid driver: %v", err)
	}
	defer validDriver.Close(ctx)

	if err := validDriver.VerifyConnectivity(ctx); err != nil {
		t.Fatalf("expected valid driver connectivity verification to succeed, got %v", err)
	}

	validSession := validDriver.NewSession(ctx, neo4j.SessionConfig{})
	defer validSession.Close(ctx)

	res, err := validSession.Run(ctx, "RETURN 1", nil)
	if err != nil {
		t.Fatalf("query failed on authenticated session: %v", err)
	}
	rec, err := res.Single(ctx)
	if err != nil {
		t.Fatalf("failed to get single record: %v", err)
	}
	val, _ := rec.Get("status")
	if val != "authenticated" {
		t.Errorf("expected status 'authenticated', got %v", val)
	}

	// 2. Failure with wrong credentials
	invalidDriver, err := neo4j.NewDriverWithContext("bolt://"+addr, neo4j.BasicAuth("admin", "wrongpassword", ""))
	if err != nil {
		t.Fatalf("failed to create invalid driver: %v", err)
	}
	defer invalidDriver.Close(ctx)

	err = invalidDriver.VerifyConnectivity(ctx)
	if err == nil {
		t.Fatal("expected invalid credentials to fail connectivity verification, but it succeeded")
	}
}

func TestNeo4jDriver_QueryErrorHandling(t *testing.T) {
	ctx := t.Context()

	db := bolt.NewSimpleDatabase(func(ctx context.Context, query string, params map[string]any) ([]string, [][]any, map[string]any, error) {
		if query == "INVALID QUERY" {
			return nil, nil, nil, bolt.NewBoltError(bolt.CodeSyntaxError, "Invalid syntax near 'INVALID'")
		}
		return []string{"ok"}, [][]any{{"yes"}}, nil, nil
	})

	_, addr := startServer(t, db)

	driver, err := neo4j.NewDriverWithContext("bolt://"+addr, neo4j.NoAuth())
	if err != nil {
		t.Fatalf("failed to create driver: %v", err)
	}
	defer driver.Close(ctx)

	session := driver.NewSession(ctx, neo4j.SessionConfig{})
	defer session.Close(ctx)

	res, err := session.Run(ctx, "INVALID QUERY", nil)
	if err == nil {
		// Driver might return error on stream consumption or Run
		_, err = res.Collect(ctx)
	}
	if err == nil {
		t.Fatal("expected query execution to fail with syntax error, got nil")
	}
}

func TestNeo4jDriver_RoutingScheme(t *testing.T) {
	ctx := t.Context()

	db := bolt.NewSimpleDatabase(func(ctx context.Context, query string, params map[string]any) ([]string, [][]any, map[string]any, error) {
		return []string{"result"}, [][]any{{"routed_ok"}}, nil, nil
	})

	_, addr := startServer(t, db)

	// Connect using neo4j:// URI scheme
	driver, err := neo4j.NewDriverWithContext("neo4j://"+addr, neo4j.NoAuth())
	if err != nil {
		t.Fatalf("failed to create driver with neo4j:// routing scheme: %v", err)
	}
	defer driver.Close(ctx)

	if err := driver.VerifyConnectivity(ctx); err != nil {
		t.Fatalf("failed to verify connectivity via neo4j:// routing: %v", err)
	}

	session := driver.NewSession(ctx, neo4j.SessionConfig{})
	defer session.Close(ctx)

	res, err := session.Run(ctx, "MATCH (n) RETURN n", nil)
	if err != nil {
		t.Fatalf("failed to run query over routed driver: %v", err)
	}
	rec, err := res.Single(ctx)
	if err != nil {
		t.Fatalf("failed to read single record: %v", err)
	}
	val, _ := rec.Get("result")
	if val != "routed_ok" {
		t.Errorf("expected routed_ok, got %v", val)
	}
}

func TestNeo4jDriver_GraphTypes_NodeAndRelationship(t *testing.T) {
	ctx := t.Context()

	node := types.Node{
		ID:        1001,
		Labels:    []string{"Person", "Developer"},
		Props:     map[string]any{"name": "Alice", "skills": []any{"Go", "GraphQL"}},
		ElementID: "node:1001",
	}

	rel := types.Relationship{
		ID:                 2001,
		StartNodeID:        1001,
		EndNodeID:          1002,
		Type:               "KNOWS",
		Props:              map[string]any{"since": int64(2020)},
		ElementID:          "rel:2001",
		StartNodeElementID: "node:1001",
		EndNodeElementID:   "node:1002",
	}

	db := bolt.NewSimpleDatabase(func(ctx context.Context, query string, params map[string]any) ([]string, [][]any, map[string]any, error) {
		return []string{"n", "r"}, [][]any{
			{node.ToStructure(), rel.ToStructure()},
		}, nil, nil
	})

	_, addr := startServer(t, db)

	driver, err := neo4j.NewDriverWithContext("bolt://"+addr, neo4j.NoAuth())
	if err != nil {
		t.Fatalf("failed to create driver: %v", err)
	}
	defer driver.Close(ctx)

	session := driver.NewSession(ctx, neo4j.SessionConfig{})
	defer session.Close(ctx)

	res, err := session.Run(ctx, "MATCH (n:Person)-[r:KNOWS]->(m) RETURN n, r", nil)
	if err != nil {
		t.Fatalf("failed to run query returning graph types: %v", err)
	}

	rec, err := res.Single(ctx)
	if err != nil {
		t.Fatalf("failed to get single record: %v", err)
	}

	nRaw, ok := rec.Get("n")
	if !ok {
		t.Fatal("missing 'n' in record")
	}
	driverNode, ok := nRaw.(neo4j.Node)
	if !ok {
		t.Fatalf("expected neo4j.Node, got %T: %v", nRaw, nRaw)
	}

	if driverNode.ElementId != "node:1001" {
		t.Errorf("expected ElementId node:1001, got %s", driverNode.ElementId)
	}
	if len(driverNode.Labels) != 2 || driverNode.Labels[0] != "Person" || driverNode.Labels[1] != "Developer" {
		t.Errorf("unexpected labels: %v", driverNode.Labels)
	}
	if driverNode.Props["name"] != "Alice" {
		t.Errorf("unexpected name property: %v", driverNode.Props["name"])
	}

	rRaw, ok := rec.Get("r")
	if !ok {
		t.Fatal("missing 'r' in record")
	}
	driverRel, ok := rRaw.(neo4j.Relationship)
	if !ok {
		t.Fatalf("expected neo4j.Relationship, got %T: %v", rRaw, rRaw)
	}

	if driverRel.ElementId != "rel:2001" {
		t.Errorf("expected ElementId rel:2001, got %s", driverRel.ElementId)
	}
	if driverRel.Type != "KNOWS" {
		t.Errorf("expected type KNOWS, got %s", driverRel.Type)
	}
	if driverRel.Props["since"] != int64(2020) {
		t.Errorf("expected since=2020, got %v", driverRel.Props["since"])
	}
}

func TestNeo4jDriver_ComplexDataTypes(t *testing.T) {
	ctx := t.Context()

	db := bolt.NewSimpleDatabase(func(ctx context.Context, query string, params map[string]any) ([]string, [][]any, map[string]any, error) {
		fields := []string{"str", "int", "flt", "bool", "bytes", "list", "map"}
		records := [][]any{
			{
				"test string",
				int64(9876543210),
				3.1415926535,
				true,
				[]byte{0xDE, 0xAD, 0xBE, 0xEF},
				[]any{"elem1", int64(2), false},
				map[string]any{"nestedKey": "nestedVal", "count": int64(10)},
			},
		}
		return fields, records, nil, nil
	})

	_, addr := startServer(t, db)

	driver, err := neo4j.NewDriverWithContext("bolt://"+addr, neo4j.NoAuth())
	if err != nil {
		t.Fatalf("failed to create driver: %v", err)
	}
	defer driver.Close(ctx)

	session := driver.NewSession(ctx, neo4j.SessionConfig{})
	defer session.Close(ctx)

	res, err := session.Run(ctx, "RETURN $all", nil)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	rec, err := res.Single(ctx)
	if err != nil {
		t.Fatalf("failed to get record: %v", err)
	}

	strVal, _ := rec.Get("str")
	if strVal != "test string" {
		t.Errorf("expected 'test string', got %v", strVal)
	}

	intVal, _ := rec.Get("int")
	if intVal != int64(9876543210) {
		t.Errorf("expected 9876543210, got %v", intVal)
	}

	fltVal, _ := rec.Get("flt")
	if fltVal != 3.1415926535 {
		t.Errorf("expected 3.1415926535, got %v", fltVal)
	}

	boolVal, _ := rec.Get("bool")
	if boolVal != true {
		t.Errorf("expected true, got %v", boolVal)
	}

	bytesVal, _ := rec.Get("bytes")
	bSlice, ok := bytesVal.([]byte)
	if !ok || len(bSlice) != 4 || bSlice[0] != 0xDE {
		t.Errorf("unexpected bytes: %v", bytesVal)
	}

	listVal, _ := rec.Get("list")
	listSlice, ok := listVal.([]any)
	if !ok || len(listSlice) != 3 || listSlice[0] != "elem1" {
		t.Errorf("unexpected list: %v", listVal)
	}

	mapVal, _ := rec.Get("map")
	mapObj, ok := mapVal.(map[string]any)
	if !ok || mapObj["nestedKey"] != "nestedVal" || mapObj["count"] != int64(10) {
		t.Errorf("unexpected map: %v", mapVal)
	}
}
