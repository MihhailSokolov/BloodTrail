// SPDX-License-Identifier: Apache-2.0

package bloodtrail

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"

	"github.com/MihhailSokolov/BloodTrail/internal/engine"
)

// TestWriteOutcomeProven pins which errors of a write call count as
// PostgreSQL's own answer.
func TestWriteOutcomeProven(t *testing.T) {
	answer := func(severity, code string) error {
		return fmt.Errorf("flush: %w", &pgconn.PgError{Severity: severity, SeverityUnlocalized: severity, Code: code})
	}
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"no error", nil, true},
		{"a constraint violation", answer("ERROR", "23505"), true},
		{"a statement timeout", answer("ERROR", "57014"), true},
		{"a serialization failure", answer("ERROR", "40001"), true},
		{"an error in a localized server's words", &pgconn.PgError{Severity: "FEHLER", SeverityUnlocalized: "ERROR", Code: "23505"}, true},
		{"an error of a server that sends no unlocalized severity", &pgconn.PgError{Severity: "ERROR", Code: "23505"}, true},
		{"COMMIT answered with ROLLBACK", pgx.ErrTxCommitRollback, true},
		{"a transaction already closed", pgx.ErrTxClosed, true},
		{"the server shutting down", answer("FATAL", "57P01"), false},
		{"a crash", answer("PANIC", "XX000"), false},
		{"a proxy's connection failure", answer("ERROR", "08006"), false},
		{"statement completion unknown", answer("ERROR", "40003"), false},
		{"a cancelled context", context.Canceled, false},
		{"a passed deadline", fmt.Errorf("timeout: %w", context.DeadlineExceeded), false},
		{"a lost connection", io.ErrUnexpectedEOF, false},
		{"an error nothing here knows", errors.New("something else"), false},
	} {
		if got := writeOutcomeProven(tc.err); got != tc.want {
			t.Errorf("%s: writeOutcomeProven(%v) = %v, want %v", tc.name, tc.err, got, tc.want)
		}
	}
}

// commitLosingServer speaks just enough of the protocol for a connection to
// open and begin a transaction, and drops it when it has read a COMMIT.
func commitLosingServer(t *testing.T) (dsn string, commitRead <-chan struct{}) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	read := make(chan struct{})
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		server := pgproto3.NewBackend(conn, conn)
		if _, err := server.ReceiveStartupMessage(); err != nil {
			return
		}
		server.Send(&pgproto3.AuthenticationOk{})
		server.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		if server.Flush() != nil {
			return
		}
		for {
			msg, err := server.Receive()
			if err != nil {
				return
			}
			if q, ok := msg.(*pgproto3.Query); ok && q.String == "commit" {
				close(read)
				return
			}
			server.Send(&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")})
			server.Send(&pgproto3.ReadyForQuery{TxStatus: 'T'})
			if server.Flush() != nil {
				return
			}
		}
	}()
	return fmt.Sprintf("postgres://user@%s/db?sslmode=disable", ln.Addr()), read
}

// TestWriteOutcomeOfACommit runs the two COMMIT failures that look alike
// through pgx: one it sent and lost the answer to, which it reports with an
// error pgconn.SafeToRetry accepts, and one it never sent because the context
// was done.
func TestWriteOutcomeOfACommit(t *testing.T) {
	ctx := context.Background()
	open := func(t *testing.T) (pgx.Tx, <-chan struct{}) {
		dsn, commitRead := commitLosingServer(t)
		conn, err := pgx.Connect(ctx, dsn)
		if err != nil {
			t.Fatalf("connect: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close(ctx) })
		tx, err := conn.Begin(ctx)
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		return tx, commitRead
	}

	t.Run("sent, and the connection lost", func(t *testing.T) {
		tx, commitRead := open(t)
		err := tx.Commit(ctx)
		<-commitRead
		if err == nil || writeOutcomeProven(err) {
			t.Fatalf("writeOutcomeProven(%v) = true for a COMMIT the server received (SafeToRetry %v), want false", err, pgconn.SafeToRetry(err))
		}
	})

	t.Run("not sent, the context being done", func(t *testing.T) {
		tx, commitRead := open(t)
		done, cancel := context.WithCancel(ctx)
		cancel()
		err := tx.Commit(done)
		if err == nil || !writeOutcomeProven(err) {
			t.Fatalf("writeOutcomeProven(%v) = false for a COMMIT that was never sent, want true", err)
		}
		select {
		case <-commitRead:
			t.Fatal("the server received the COMMIT; the test would be vacuous")
		default:
		}
	})
}

// TestBatchWritesNoteAnUnknownOutcome: every call of a batch that can flush
// marks the scope exactly when its error leaves the outcome open. The error
// itself reaches the caller unchanged.
func TestBatchWritesNoteAnUnknownOutcome(t *testing.T) {
	node := func() *graph.Node {
		return graph.PrepareNode(graph.NewProperties().Set("objectid", "x"), graph.StringKind("A"))
	}
	relationship := &graph.Relationship{StartID: 1, EndID: 2, Kind: graph.StringKind("E"), Properties: graph.NewProperties()}
	lost := fmt.Errorf("flush: %w", io.ErrUnexpectedEOF)
	refused := &pgconn.PgError{Severity: "ERROR", Code: "23505"}

	for _, tc := range []struct {
		name string
		call func(b *observingBatch) error
	}{
		{"CreateNode", func(b *observingBatch) error { return b.CreateNode(node()) }},
		{"CreateNodes", func(b *observingBatch) error { _, err := b.CreateNodes([]*graph.Node{node()}); return err }},
		{"DeleteNode", func(b *observingBatch) error { return b.DeleteNode(1) }},
		{"UpdateNodeBy", func(b *observingBatch) error {
			return b.UpdateNodeBy(graph.NodeUpdate{Node: node(), IdentityProperties: []string{"objectid"}})
		}},
		{"UpdateNodes", func(b *observingBatch) error { return b.UpdateNodes([]*graph.Node{node()}) }},
		{"CreateRelationship", func(b *observingBatch) error { return b.CreateRelationship(relationship) }},
		{"CreateRelationshipByIDs", func(b *observingBatch) error {
			return b.CreateRelationshipByIDs(1, 2, relationship.Kind, graph.NewProperties()) //nolint:staticcheck // SA1019: the deprecated call is what is under test.
		}},
		{"DeleteRelationship", func(b *observingBatch) error { return b.DeleteRelationship(1) }},
		{"UpdateRelationshipBy", func(b *observingBatch) error {
			return b.UpdateRelationshipBy(graph.RelationshipUpdate{Relationship: relationship, Start: node(), End: node(), StartIdentityProperties: []string{"objectid"}, EndIdentityProperties: []string{"objectid"}})
		}},
		{"Commit", func(b *observingBatch) error { return b.Commit() }},
	} {
		for _, outcome := range []struct {
			name string
			err  error
			want bool
		}{{"success", nil, false}, {"refused", refused, false}, {"connection lost", lost, true}} {
			t.Run(tc.name+"/"+outcome.name, func(t *testing.T) {
				err := outcome.err
				scope := engine.NewWriteScope()
				b := &observingBatch{scope: scope, eng: disabledEngine(), Batch: &fakeNodeBatchCreator{createNodesErr: err, fakeBatch: &fakeBatch{
					createNodeErr: err, deleteNodeErr: err, updateNodeByErr: err, updateNodesErr: err, createRelationshipErr: err,
					createRelByIDsErr: err, deleteRelationshipErr: err, updateRelationshipByErr: err, commitErr: err,
				}}}
				if got := tc.call(b); got != err {
					t.Fatalf("returned %v, want the batch's own %v", got, err)
				}
				if _, got := scope.OutcomeUnknown(); got != outcome.want {
					t.Fatalf("outcome unknown = %v, want %v", got, outcome.want)
				}
			})
		}
	}
}

// TestQueryWritesOfABatchNeverProveTheirOutcome: dawgs' query builder returns
// nil for a statement that failed, so a batch's Delete, Update and updating
// Query or Fetch leave the outcome open whatever they return. In a
// transaction, whose COMMIT shows it, they do not; nor does a read.
func TestQueryWritesOfABatchNeverProveTheirOutcome(t *testing.T) {
	readNodes := func(graph.Result) error { return nil }
	for _, tc := range []struct {
		name  string
		call  func(n graph.NodeQuery, r graph.RelationshipQuery) error
		write bool
	}{
		{"node delete", func(n graph.NodeQuery, _ graph.RelationshipQuery) error { return n.Delete() }, true},
		{"node update", func(n graph.NodeQuery, _ graph.RelationshipQuery) error { return n.Update(graph.NewProperties()) }, true},
		{"node updating query", func(n graph.NodeQuery, _ graph.RelationshipQuery) error {
			return n.Query(readNodes, query.Delete(query.Node()))
		}, true},
		{"node updating fetch", func(n graph.NodeQuery, _ graph.RelationshipQuery) error {
			return n.Fetch(func(graph.Cursor[*graph.Node]) error { return nil }, query.Delete(query.Node()))
		}, true},
		{"node reading query", func(n graph.NodeQuery, _ graph.RelationshipQuery) error {
			return n.Query(readNodes, query.Returning(query.Node()))
		}, false},
		{"relationship delete", func(_ graph.NodeQuery, r graph.RelationshipQuery) error { return r.Delete() }, true},
		{"relationship delete by kind", func(_ graph.NodeQuery, r graph.RelationshipQuery) error {
			return r.Filter(query.Kind(query.Relationship(), graph.StringKind("E"))).Delete()
		}, true},
		{"relationship update", func(_ graph.NodeQuery, r graph.RelationshipQuery) error { return r.Update(graph.NewProperties()) }, true},
		{"relationship updating query", func(_ graph.NodeQuery, r graph.RelationshipQuery) error {
			return r.Query(readNodes, query.Delete(query.Relationship()))
		}, true},
		{"relationship reading query", func(_ graph.NodeQuery, r graph.RelationshipQuery) error {
			return r.Query(readNodes, query.Returning(query.Relationship()))
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inBatch, inTx := engine.NewWriteScope(), engine.NewWriteScope()
			b := &observingBatch{scope: inBatch, eng: disabledEngine(), Batch: &fakeBatch{nodesReturn: &fakeNodeQuery{}, relationshipsReturn: &mockRelationshipQuery{}}}
			tx := &observingTransaction{scope: inTx, eng: disabledEngine(), Transaction: &fakeTransaction{nodesReturn: &fakeNodeQuery{}, relationshipsReturn: &mockRelationshipQuery{}}}
			if err := tc.call(b.Nodes(), b.Relationships()); err != nil {
				t.Fatalf("in the batch: %v", err)
			}
			if err := tc.call(tx.Nodes(), tx.Relationships()); err != nil {
				t.Fatalf("in the transaction: %v", err)
			}
			if _, got := inBatch.OutcomeUnknown(); got != tc.write {
				t.Errorf("in a batch: outcome unknown = %v, want %v", got, tc.write)
			}
			if _, got := inTx.OutcomeUnknown(); got {
				t.Error("in a transaction: outcome unknown, want it left to the COMMIT")
			}
		})
	}
}

// TestSettledFailuresNoteAnUnknownOutcome does the same for the writes the
// driver settles itself. A write that was rolled back, or never sent, leaves
// nothing open.
func TestSettledFailuresNoteAnUnknownOutcome(t *testing.T) {
	ctx := context.Background()
	refused := error(&pgconn.PgError{Severity: "ERROR", Code: "23505"})
	written := func() *engine.WriteScope {
		scope := engine.NewWriteScope()
		scope.Changes().RecordNodeID(1)
		return scope
	}
	for _, tc := range []struct {
		name   string
		settle func(scope *engine.WriteScope)
		want   bool
	}{
		{"final COMMIT lost", func(s *engine.WriteScope) {
			resolveWriteTransactionFailure(ctx, disabledEngine(), &observingTransaction{scope: s}, nil, io.ErrUnexpectedEOF)
		}, true},
		{"final COMMIT refused", func(s *engine.WriteScope) {
			resolveWriteTransactionFailure(ctx, disabledEngine(), &observingTransaction{scope: s}, nil, refused)
		}, false},
		{"the delegate failed", func(s *engine.WriteScope) {
			resolveWriteTransactionFailure(ctx, disabledEngine(), &observingTransaction{scope: s}, io.ErrUnexpectedEOF, io.ErrUnexpectedEOF)
		}, false},
		{"panic after the delegate returned", func(s *engine.WriteScope) {
			settleWriteTransactionPanic(ctx, disabledEngine(), &observingTransaction{scope: s}, true, nil)
		}, true},
		{"COMMIT called by the delegate lost", func(s *engine.WriteScope) {
			_ = (&observingTransaction{scope: s, eng: disabledEngine(), Transaction: &fakeTransaction{commitErr: io.ErrUnexpectedEOF}}).Commit()
		}, true},
		{"COMMIT called by the delegate refused", func(s *engine.WriteScope) {
			_ = (&observingTransaction{scope: s, eng: disabledEngine(), Transaction: &fakeTransaction{commitErr: refused}}).Commit()
		}, false},
		{"COMMIT called by the delegate panicked", func(s *engine.WriteScope) {
			(&observingTransaction{scope: s, eng: disabledEngine()}).settleCommitPanic()
		}, true},
		{"Run or WipeGraph: COMMIT lost", func(s *engine.WriteScope) {
			settleOverrideWrite(ctx, disabledEngine(), s, io.ErrUnexpectedEOF, true, "test")
		}, true},
		{"Run or WipeGraph: the statement failed", func(s *engine.WriteScope) {
			settleOverrideWrite(ctx, disabledEngine(), s, io.ErrUnexpectedEOF, false, "test")
		}, false},
		{"Run or WipeGraph: success", func(s *engine.WriteScope) {
			settleOverrideWrite(ctx, disabledEngine(), s, nil, true, "test")
		}, false},
		{"kind delete lost", func(s *engine.WriteScope) {
			settleDeleteFailure(ctx, disabledEngine(), s, "DeleteNodesByKinds", io.ErrUnexpectedEOF)
		}, true},
		{"kind delete refused", func(s *engine.WriteScope) {
			settleDeleteFailure(ctx, disabledEngine(), s, "DeleteNodesByKinds", refused)
		}, false},
		{"kind delete never sent", func(s *engine.WriteScope) {
			settleDeleteFailure(ctx, disabledEngine(), s, "DeleteNodesByKinds", fmt.Errorf("acquire connection for node delete: %w", context.Canceled))
		}, false},
		{"kind delete panicked", func(s *engine.WriteScope) {
			settleOverridePanic(ctx, disabledEngine(), s, "test")
		}, true},
		{"write in a read transaction", func(s *engine.WriteScope) {
			(&readWrites{eng: disabledEngine(), scope: s}).settle()
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scope := written()
			tc.settle(scope)
			if _, got := scope.OutcomeUnknown(); got != tc.want {
				t.Fatalf("outcome unknown = %v, want %v", got, tc.want)
			}
		})
	}
}
