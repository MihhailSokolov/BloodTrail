// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"
	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// The benchmarks in this file measure the per-row and per-query work the
// Cypher serving path does, so that the two dialects' costs can be compared
// on one machine. Run them once per dawgs build: the translate gate runs the
// linked dawgs' translator, and graphtest.TestDialect is the linked dialect.

// benchUserKind and benchDomainKind are the benchmark replica's node kinds.
const (
	benchUserKind   snapshot.KindID = 1
	benchDomainKind snapshot.KindID = 2
)

// benchUserBag is a User property bag shaped like the ones BloodHound's
// ingest writes: text, booleans, epoch integers and the list properties every
// user carries (serviceprincipalnames and sidhistory, usually empty).
func benchUserBag(i int) []byte {
	spns := "[]"
	if i%10 == 0 {
		spns = fmt.Sprintf(`["MSSQLSvc/host%d.corp.local:1433", "HTTP/web%d.corp.local"]`, i, i)
	}
	return []byte(fmt.Sprintf(`{"name": "USER%d@CORP.LOCAL", "objectid": "S-1-5-21-1-2-3-%d", `+
		`"domain": "CORP.LOCAL", "domainsid": "S-1-5-21-1-2-3", "samaccountname": "user%d", `+
		`"distinguishedname": "CN=USER%d,CN=USERS,DC=CORP,DC=LOCAL", "enabled": %t, `+
		`"hasspn": %t, "admincount": false, "sensitive": false, "dontreqpreauth": false, `+
		`"passwordnotreqd": false, "unconstraineddelegation": false, "pwdneverexpires": true, `+
		`"whencreated": 1700000000, "pwdlastset": 1700000000, "lastlogon": 1700086400, `+
		`"lastlogontimestamp": 1700086400, "serviceprincipalnames": %s, "sidhistory": []}`,
		i, 1000+i, i, i, i%3 != 0, i%10 == 0, spns))
}

// buildBenchUserSnapshot builds a replica of users User nodes and one Domain.
func buildBenchUserSnapshot(b *testing.B, users int) *snapshot.View {
	b.Helper()

	sb := snapshot.NewBuilder(1)
	sb.SetKinds(map[snapshot.KindID]string{benchUserKind: "User", benchDomainKind: "Domain"})
	for i := 0; i < users; i++ {
		if err := sb.AddNode(uint64(i+1), []snapshot.KindID{benchUserKind}, benchUserBag(i)); err != nil {
			b.Fatalf("AddNode: %v", err)
		}
	}
	if err := sb.AddNode(uint64(users+1), []snapshot.KindID{benchDomainKind}, []byte(`{"name": "CORP.LOCAL", "functionallevel": "2016"}`)); err != nil {
		b.Fatalf("AddNode: %v", err)
	}
	snap, err := sb.Build()
	if err != nil {
		b.Fatalf("Build: %v", err)
	}
	return snapshot.NewView(snap)
}

// BenchmarkMaterializeUserNode is the per-row cost of turning one replica
// node into the graph.Node a served answer returns, under each dialect's
// value rules.
func BenchmarkMaterializeUserNode(b *testing.B) {
	view := buildBenchUserSnapshot(b, 1000)
	for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
		b.Run(d.String(), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := materializeNodeAs(view, snapshot.NodeID(i%1000), d); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkTryCypherUserScans serves the shapes whose engine time grew most
// under dawgs v1.0 in the release benchmark, all of them full-kind User scans
// returning many nodes, plus a one-row query for the fixed per-query cost.
func BenchmarkTryCypherUserScans(b *testing.B) {
	view := buildBenchUserSnapshot(b, 20000)
	e := New(pg.NewDriver(size.Gibibyte, nil), nil, Config{
		Enabled: true,
		Dialect: graphtest.TestDialect(),
		Log:     slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelInfo})),
	})
	e.snap.Store(view)
	markDialectConfirmed(e)

	ctx := context.Background()
	for _, tc := range []struct{ name, text string }{
		{"property_scan", `MATCH (u:User) WHERE u.enabled = true RETURN u LIMIT 1000`},
		{"negated_filter", `MATCH (u:User) WHERE NOT u.enabled = false RETURN u LIMIT 1000`},
		{"existence_check", `match (u:User) where u.serviceprincipalnames is not null return u limit 1000`},
		{"large_result", `MATCH (u:User) RETURN u LIMIT 5000`},
		{"one_row", `MATCH (n:Domain) RETURN n`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				result, ok := e.TryCypher(ctx, nil, tc.text, nil)
				if !ok {
					b.Fatalf("declined: %s", tc.text)
				}
				for result.Next() {
					var node graph.Node
					if !result.Mapper().Map(result.Values()[0], &node) {
						b.Fatalf("row does not map to a node")
					}
				}
				if err := result.Error(); err != nil {
					b.Fatal(err)
				}
				result.Close()
			}
		})
	}
}

// benchKindPattern matches a label or relationship type after `:` or `|`.
var benchKindPattern = regexp.MustCompile(`[:|]\s*([A-Za-z_][A-Za-z0-9_]*)`)

// BenchmarkTranslateGate is the per-query cost of translating Cypher through
// the linked dawgs' translator, which TryCypher does for every query it
// plans, over BloodHound's pre-built queries.
func BenchmarkTranslateGate(b *testing.B) {
	// Every label and relationship type the corpus names, so that each query
	// translates as it would against a BloodHound kind table. A word picked
	// up from inside a string literal only adds an unused kind.
	var texts []string
	for _, file := range []string{"agt.json", "agi.json", "selectors.json"} {
		data, err := os.ReadFile(filepath.Join("..", "..", "testdata", "prebuilt", file))
		if err != nil {
			b.Fatalf("read %s: %v", file, err)
		}
		var entries []struct {
			Query string `json:"query"`
		}
		if err := json.Unmarshal(data, &entries); err != nil {
			b.Fatalf("decode %s: %v", file, err)
		}
		for _, entry := range entries {
			texts = append(texts, entry.Query)
		}
	}
	seen := map[string]bool{}
	for _, text := range texts {
		for _, m := range benchKindPattern.FindAllStringSubmatch(text, -1) {
			seen[m[1]] = true
		}
	}
	var names []string
	for name := range seen {
		names = append(names, name)
	}
	sort.Strings(names)
	kinds := map[snapshot.KindID]string{}
	for i, name := range names {
		kinds[snapshot.KindID(i+1)] = name
	}
	sb := snapshot.NewBuilder(1)
	sb.SetKinds(kinds)
	snap, err := sb.Build()
	if err != nil {
		b.Fatalf("Build: %v", err)
	}
	view := snapshot.NewView(snap)

	var queries []*cypher.RegularQuery
	for _, text := range texts {
		rq, err := frontend.ParseCypher(frontend.NewContext(), text)
		if err != nil {
			continue
		}
		if _, ok := translateGate(context.Background(), cypher.Copy(rq), view, graphtest.TestDialect()); ok {
			queries = append(queries, rq)
		}
	}
	if len(queries) == 0 {
		b.Fatal("no pre-built query translates")
	}

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		translateGate(ctx, cypher.Copy(queries[i%len(queries)]), view, graphtest.TestDialect())
	}
}
