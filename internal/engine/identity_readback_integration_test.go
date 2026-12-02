// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// unresolvedMember mirrors BloodHound's ein.IngestibleEndpoint, the struct
// its ingest of a group member SharpHound could not resolve to a SID puts
// into the endpoint properties as the identity VALUE.
type unresolvedMember struct {
	Value    string
	Matchers []struct{ Key, Operator, Value string }
	MatchBy  int
	Kind     graph.Kind
}

func identityOf(t *testing.T, property string, value any) NodeIdentity {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("json.Marshal(%v): %v", value, err)
	}
	return NodeIdentity{Property: property, JSON: string(encoded)}
}

// withUniquePropertyIndex creates the unique expression index a schema
// declaring property as a node constraint would (withObjectIDUniqueIndex's
// doc), dropping it on cleanup.
func withUniquePropertyIndex(t *testing.T, pgDriver *pg.Driver, pool *pgxpool.Pool, property string) {
	t.Helper()
	graphModel, ok := pgDriver.DefaultGraph()
	if !ok {
		t.Fatalf("no default graph is set")
	}
	table := graphModel.Partitions.Node.Name
	name := table + "_" + property + "_constraint"
	if _, err := pool.Exec(context.Background(), fmt.Sprintf(
		"create unique index %s on %s using btree ((%s.properties->>'%s'))", name, table, table, property)); err != nil {
		t.Fatalf("create the %s unique index: %v", property, err)
	}
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), "drop index if exists "+name); err != nil {
			t.Errorf("drop the %s unique index: %v", property, err)
		}
	})
}

// TestIdentityArbiterAsksPostgreSQL: the probe answers with PostgreSQL's own
// ON CONFLICT inference -- a property with a unique index can be an upsert's
// identity, one without cannot -- and refuses a name it would have to quote.
func TestIdentityArbiterAsksPostgreSQL(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)
	withObjectIDUniqueIndex(t, pgDriver, pool)

	graphModel, _ := pgDriver.DefaultGraph()
	eng := New(pgDriver, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
	defer stopEngineAndCloseWritePool(eng)
	db := eng.writePool.db(eng.pool, eng.cfg.Log)

	for property, want := range map[string]bool{"objectid": true, "distinguishedname": false} {
		got, err := identityArbiter(ctx, db, graphModel.Partitions.Node.Name, property)
		if err != nil || got != want {
			t.Fatalf("identityArbiter(%s) = (%v, %v), want (%v, nil)", property, got, err, want)
		}
	}
	if _, err := identityArbiter(ctx, db, graphModel.Partitions.Node.Name, "a'b"); err == nil {
		t.Fatal("identityArbiter accepted a name it would have had to quote")
	}
}

// TestIdentityKeyedUpsertReadsBackWhatPostgreSQLHolds drives read-back for
// identity keys -- the shape BloodHound's upsert of an unresolved group
// member records -- against rows written behind the replica's back, standing
// in for what the write created, and compares the served answer with
// PostgreSQL's.
func TestIdentityKeyedUpsertReadsBackWhatPostgreSQLHolds(t *testing.T) {
	const groupOID = "S-1-5-21-9-512"
	nodeKind := graph.StringKind("IdentityNode")
	edgeKind := graph.StringKind("IdentityMemberOf")
	structDN := unresolvedMember{Value: "DN=CN=STRUCT,OU=X,DC=OTHER,DC=LOCAL", Kind: graph.StringKind("User")}
	structOID := unresolvedMember{Value: "S-1-5-21-9-STRUCT", Kind: graph.StringKind("User")}

	cases := []struct {
		name string
		// index is the property a unique index is created on, besides
		// objectid's ("" for none).
		index string
		// seedProperty/seedValue name the member node seeded behind the
		// replica's back, with an edge into the group.
		seedProperty string
		seedValue    any
		// start is the triple's start identity; the end is the group's
		// objectid as an identity.
		start      func(t *testing.T) NodeIdentity
		incomplete bool
		wantState  int32
		wantEdge   bool
		// wantLookups are the properties read-back looks nodes up by: a
		// property no unique index covers must never be among them.
		wantLookups []string
	}{
		{
			name:         "a struct-valued objectid is found through the text PostgreSQL computes",
			seedProperty: "objectid", seedValue: structOID,
			start:     func(t *testing.T) NodeIdentity { return identityOf(t, "objectid", structOID) },
			wantState: stateServing, wantEdge: true, wantLookups: []string{"objectid"},
		},
		{
			name:  "a struct-valued distinguishedname under a unique index is found",
			index: "distinguishedname", seedProperty: "distinguishedname", seedValue: structDN,
			start:     func(t *testing.T) NodeIdentity { return identityOf(t, "distinguishedname", structDN) },
			wantState: stateServing, wantEdge: true, wantLookups: []string{"distinguishedname", "objectid"},
		},
		{
			name:         "an unindexed distinguishedname is never looked up; the group's fan-out finds the edge",
			seedProperty: "distinguishedname", seedValue: "DN=CN=PLAIN,OU=X,DC=OTHER,DC=LOCAL",
			start: func(t *testing.T) NodeIdentity {
				return identityOf(t, "distinguishedname", "DN=CN=PLAIN,OU=X,DC=OTHER,DC=LOCAL")
			},
			wantState: stateServing, wantEdge: true, wantLookups: []string{"objectid"},
		},
		{
			name:      "BloodHound's own shape in a failed batch: neither endpoint is nameable, and it is skipped",
			start:     func(t *testing.T) NodeIdentity { return identityOf(t, "distinguishedname", structDN) },
			wantState: stateServing, incomplete: true, wantLookups: []string{"objectid"},
		},
		{
			name:      "the same shape in a clean commit fails closed",
			start:     func(t *testing.T) NodeIdentity { return identityOf(t, "distinguishedname", structDN) },
			wantState: stateFallback, wantLookups: []string{"objectid"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dsn := graphtest.PGAvailable(t)
			ctx := context.Background()
			pgDriver, pool := graphtest.OpenPG(t, dsn)
			graphtest.WipeGraph(t, pgDriver)
			withObjectIDUniqueIndex(t, pgDriver, pool)
			if tc.index != "" {
				withUniquePropertyIndex(t, pgDriver, pool, tc.index)
			}
			if _, err := pgDriver.AssertKinds(ctx, graph.Kinds{nodeKind, edgeKind}); err != nil {
				t.Fatalf("assert kinds: %v", err)
			}
			graphModel, _ := pgDriver.DefaultGraph()

			var group graph.ID
			if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
				node, err := tx.CreateNode(graph.NewProperties().Set("objectid", groupOID), nodeKind)
				if err != nil {
					return err
				}
				group = node.ID
				return nil
			}); err != nil {
				t.Fatalf("seed the group: %v", err)
			}

			eng := New(pgDriver, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
			defer stopEngineAndCloseWritePool(eng)
			parkRebuildLoop(eng)
			adoptOneRebuild(t, ctx, eng)

			// What the write created, written behind the replica's back.
			if tc.seedProperty != "" {
				encoded, err := json.Marshal(tc.seedValue)
				if err != nil {
					t.Fatalf("encode the seeded value: %v", err)
				}
				if _, err := pool.Exec(ctx, `
					WITH member AS (
						INSERT INTO node (graph_id, kind_ids, properties)
						VALUES ($1, ARRAY[$2::smallint], jsonb_build_object($3::text, $4::jsonb, 'name', 'MEMBER'))
						RETURNING id
					)
					INSERT INTO edge (graph_id, start_id, end_id, kind_id, properties)
					SELECT $1, member.id, $5, $6::smallint, '{}'::jsonb FROM member`,
					graphModel.ID, kindIDByName(t, pool, nodeKind.String()), tc.seedProperty, string(encoded),
					int64(group), kindIDByName(t, pool, edgeKind.String())); err != nil {
					t.Fatalf("seed the member: %v", err)
				}
			}

			scope := NewWriteScope()
			start, end := tc.start(t), identityOf(t, "objectid", groupOID)
			if tc.seedProperty == "" {
				end = identityOf(t, "objectid", unresolvedMember{Value: groupOID, Kind: graph.StringKind("Group")})
			}
			scope.Changes().RecordEdgeTripleByIdentity(start, end, edgeKind)
			scope.Changes().RecordNodeIdentity(start)
			scope.Changes().RecordNodeIdentity(end)
			if tc.incomplete {
				scope.Changes().RecordWriteIncomplete("the batch failed")
			}

			lookedUp := map[string]struct{}{}
			previousLookup := nodesByIdentityLookup
			t.Cleanup(func() { nodesByIdentityLookup = previousLookup })
			nodesByIdentityLookup = func(ctx context.Context, db planSafeDB, graphID int32, property string, batch []string,
				named map[string][]NodeIdentity, rows *[]nodeState, identToIDs map[NodeIdentity][]uint64) error {
				lookedUp[property] = struct{}{}
				return previousLookup(ctx, db, graphID, property, batch, named, rows, identToIDs)
			}
			eng.Apply(ctx, scope)

			gotLookups := make([]string, 0, len(lookedUp))
			for property := range lookedUp {
				gotLookups = append(gotLookups, property)
			}
			sort.Strings(gotLookups)
			if !reflect.DeepEqual(gotLookups, tc.wantLookups) {
				t.Fatalf("read-back looked nodes up by %v, want %v", gotLookups, tc.wantLookups)
			}
			if got := eng.state.Load(); got != tc.wantState {
				t.Fatalf("state = %d after the apply, want %d", got, tc.wantState)
			}
			if tc.wantState != stateServing {
				return
			}

			edgeQuery := `MATCH (s:IdentityNode)-[:IdentityMemberOf]->(e:IdentityNode) WHERE e.objectid = '` + groupOID + `' RETURN s.name, e.objectid`
			servedRows, oracleRows := servedAndOracleRows(t, pgDriver, eng, edgeQuery)
			var want []string
			if tc.wantEdge {
				want = []string{"string:MEMBER|string:" + groupOID + "|"}
			}
			if !reflect.DeepEqual(servedRows, want) || !reflect.DeepEqual(oracleRows, want) {
				t.Fatalf("engine served %v, PostgreSQL returns %v, want both %v", servedRows, oracleRows, want)
			}
			assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
				{`MATCH (n:IdentityNode) RETURN count(n)`, true},
				{`MATCH (n:IdentityNode) WHERE n.name = 'MEMBER' RETURN n.name`, true},
			})
		})
	}
}
