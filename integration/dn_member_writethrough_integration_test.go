// SPDX-License-Identifier: Apache-2.0

//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"testing"

	"github.com/specterops/dawgs"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"

	bloodtrail "github.com/MihhailSokolov/BloodTrail"
)

// dnIngestEndpoint mirrors BloodHound's ein.IngestibleEndpoint: its ingest of
// a group member SharpHound could not resolve to a SID (a "DN=" member,
// graphify's ingestDNRelationship) puts this struct into the endpoint
// properties as the identity VALUE -- distinguishedname for the member,
// objectid for the group.
type dnIngestEndpoint struct {
	Value    string
	Matchers []struct{ Key, Operator, Value string }
	MatchBy  int
	Kind     graph.Kind
}

var (
	dnUserKind     = graph.StringKind("DNUser")
	dnGroupKind    = graph.StringKind("DNGroup")
	dnMemberOfKind = graph.StringKind("DNMemberOf")
)

// dnRegularMember is graphify's upsert of an ordinary member: both endpoints
// identified by objectid.
func dnRegularMember(i int, groupOID string) graph.RelationshipUpdate {
	return graph.RelationshipUpdate{
		Relationship:            graph.PrepareRelationship(graph.AsProperties(map[string]any{"isacl": false}), dnMemberOfKind),
		Start:                   graph.PrepareNode(graph.AsProperties(map[string]any{"objectid": fmt.Sprintf("S-1-5-21-31-%d", 10000+i)}), dnUserKind),
		StartIdentityKind:       dnUserKind,
		StartIdentityProperties: []string{"objectid"},
		End:                     graph.PrepareNode(graph.AsProperties(map[string]any{"objectid": groupOID}), dnGroupKind),
		EndIdentityKind:         dnUserKind,
		EndIdentityProperties:   []string{"objectid"},
	}
}

// dnUnresolvedMember is graphify's ingestDNRelationship upsert.
func dnUnresolvedMember(groupOID string) graph.RelationshipUpdate {
	source := dnIngestEndpoint{Value: "DN=CN=UNRESOLVED,OU=X,DC=OTHER,DC=LOCAL", Kind: dnUserKind}
	target := dnIngestEndpoint{Value: groupOID, Kind: dnGroupKind}
	return graph.RelationshipUpdate{
		Relationship:            graph.PrepareRelationship(graph.AsProperties(map[string]any{"isacl": false, "isprimarygroup": false}), dnMemberOfKind),
		Start:                   graph.PrepareNode(graph.AsProperties(map[string]any{"distinguishedname": source}), dnUserKind),
		StartIdentityKind:       dnUserKind,
		StartIdentityProperties: []string{"distinguishedname"},
		End:                     graph.PrepareNode(graph.AsProperties(map[string]any{"objectid": target}), dnGroupKind),
		EndIdentityKind:         dnUserKind,
		EndIdentityProperties:   []string{"objectid"},
	}
}

// cypherRows runs text through db and renders each row's values, sorted.
func cypherRows(t *testing.T, ctx context.Context, db graph.Database, text string) []string {
	t.Helper()
	var rows []string
	if err := db.ReadTransaction(ctx, func(tx graph.Transaction) error {
		result := tx.Query(text, nil)
		defer result.Close()
		for result.Next() {
			rows = append(rows, fmt.Sprint(result.Values()))
		}
		return result.Error()
	}); err != nil {
		t.Fatalf("query %q: %v", text, err)
	}
	sort.Strings(rows)
	return rows
}

// TestDNMemberUploadKeepsTheReplicaServing: an upload carrying a group member
// SharpHound could not resolve (BloodHound's own upsert shape, struct values
// and all) must not cost a rebuild. Before identity keys the observer could
// not key that write, so the upload's BatchOperation recorded a fallback and
// the whole replica was reloaded after every such upload.
//
// The upload also pins what stock dawgs does with it, which the replica has
// to mirror: dawgs cannot run the member's upsert (it rejects the struct
// identity, or mixed identity properties, before any SQL), the flush buffer
// carrying it is never cleared, and every relationship upsert from that flush
// on is lost while the batch reports an error. The replica must agree with
// that PostgreSQL, not with the upload.
func TestDNMemberUploadKeepsTheReplicaServing(t *testing.T) {
	cases := []struct {
		name          string
		before, after int
	}{
		{"after a full flush buffer", 2001, 2500},
		{"in a small upload", 100, 100},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dsn := graphtest.PGAvailable(t)
			ctx := context.Background()
			buf := installLogCapture(t)

			oracle, pool := graphtest.OpenPG(t, dsn)
			graphtest.WipeGraph(t, oracle)

			bt, err := dawgs.Open(ctx, bloodtrail.DriverName, dawgs.Config{ConnectionString: dsn, GraphQueryMemoryLimit: size.Gibibyte, Pool: pool})
			if err != nil {
				t.Fatalf("open bloodtrail: %v", err)
			}
			t.Cleanup(func() { _ = bt.Close(ctx) })
			d := bt.(*bloodtrail.Driver)

			// BloodHound's schema: the unique objectid index its upserts need
			// (writethrough_differential_integration_test.go's package doc).
			graphDef := graph.Graph{
				Name:            graphtest.GraphName,
				Nodes:           graph.Kinds{dnUserKind, dnGroupKind},
				Edges:           graph.Kinds{dnMemberOfKind},
				NodeConstraints: []graph.Constraint{{Field: "objectid", Type: graph.BTreeIndex}},
			}
			if err := bt.AssertSchema(ctx, graph.Schema{Graphs: []graph.Graph{graphDef}, DefaultGraph: graphDef}); err != nil {
				t.Fatalf("assert schema: %v", err)
			}
			waitForBootLoad(t, d)
			waitForBootRebuildCounted(t, d, "before the upload")

			groupOID := fmt.Sprintf("S-1-5-21-31-%d-512", i)
			rebuilds := bloodtrail.TestingEngine(d).RebuildCount()
			fallbacks := markerCount(buf, fallbackEnteredMarker)

			var callErrors []error
			batchErr := bt.BatchOperation(ctx, func(b graph.Batch) error {
				for j := 0; j < tc.before; j++ {
					if err := b.UpdateRelationshipBy(dnRegularMember(j, groupOID)); err != nil {
						callErrors = append(callErrors, err)
					}
				}
				if err := b.UpdateRelationshipBy(dnUnresolvedMember(groupOID)); err != nil {
					callErrors = append(callErrors, err)
				}
				for j := tc.before; j < tc.before+tc.after; j++ {
					if err := b.UpdateRelationshipBy(dnRegularMember(j, groupOID)); err != nil {
						callErrors = append(callErrors, err)
					}
				}
				return errors.Join(callErrors...)
			})
			if batchErr == nil {
				t.Fatal("the upload succeeded; stock dawgs is expected to fail the flush carrying the unresolved member")
			}

			if got := markerCount(buf, fallbackEnteredMarker) - fallbacks; got != 0 {
				t.Fatalf("the upload entered fallback %d time(s), want 0\ncaptured log:\n%s", got, buf.String())
			}
			if got := bloodtrail.TestingEngine(d).RebuildCount(); got != rebuilds {
				t.Fatalf("RebuildCount = %d after the upload, want %d unchanged", got, rebuilds)
			}
			if _, serving := bloodtrail.TestingEngine(d).Fresh(); !serving {
				t.Fatal("the engine is not serving after the upload")
			}

			for _, text := range []string{
				`MATCH (s:DNUser)-[:DNMemberOf]->(g:DNGroup) RETURN count(s)`,
				`MATCH (n:DNUser) RETURN count(n)`,
				`MATCH (n:DNGroup) RETURN n.objectid`,
				`MATCH (s:DNUser)-[:DNMemberOf]->(g:DNGroup) WHERE s.objectid = 'S-1-5-21-31-10000' RETURN g.objectid`,
			} {
				served := markerCount(buf, cypherServedMarker)
				got := cypherRows(t, ctx, bt, text)
				if markerCount(buf, cypherServedMarker) == served {
					t.Fatalf("%q was not served by the engine", text)
				}
				if want := cypherRows(t, ctx, oracle, text); fmt.Sprint(got) != fmt.Sprint(want) {
					t.Fatalf("%q: engine served %v, PostgreSQL returns %v", text, got, want)
				}
			}
		})
	}
}
