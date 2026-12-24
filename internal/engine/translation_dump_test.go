// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"
	"github.com/specterops/dawgs/cypher/models/pgsql/translate"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// refusedByRule are the reasons TryCypher gives for leaving a query to PostgreSQL because of what
// the query is. Any other outcome under dumpEngines -- an answer, or a decline over the data, a
// budget or the PostgreSQL they do not have -- means the engine takes on queries of that shape.
var refusedByRule = []string{
	reasonParams, reasonUnsupported, reasonTranslateGate, reasonShortestSemantics, reasonColumnNames, reasonSortKey,
}

// brokenHarness are the reasons that say nothing about the query: with one of them the dump would
// report that the engine answers nothing, which reads as good news.
var brokenHarness = []string{reasonDisabled, reasonDialect, reasonNoSnapshot, reasonMultiGraph}

// kindInText and propertyInText find what a query's text could name as a kind or a property. They read
// the text, not dawgs' parse of it, so that the kind table, whose ids appear in the SQL, does not
// depend on the dawgs version.
var (
	kindInText     = regexp.MustCompile(`[:|]\s*:?\s*([A-Za-z_][A-Za-z0-9_]*)`)
	propertyInText = regexp.MustCompile(`\.\s*([A-Za-z_][A-Za-z0-9_]*)`)
)

type dumpedQuery struct {
	Cypher string         `json:"cypher"`
	Params map[string]any `json:"params,omitempty"`
}

type dumpedTranslation struct {
	Dawgs string `json:"dawgs"`
	dumpedQuery
	SQL    string `json:"sql,omitempty"`
	Err    string `json:"err,omitempty"`
	Served bool   `json:"served"`
}

// TestDumpTranslations writes, for each query of $BLOODTRAIL_DUMP_QUERIES, the SQL the linked
// dawgs makes of it and whether the engine answers it, to $BLOODTRAIL_DUMP_OUT, both one JSON
// object per line. It is build/dawgs-diff.sh's way into the engine, run once per dawgs version,
// and a test only because the translation gate is not exported.
func TestDumpTranslations(t *testing.T) {
	in, out := os.Getenv("BLOODTRAIL_DUMP_QUERIES"), os.Getenv("BLOODTRAIL_DUMP_OUT")
	if in == "" || out == "" {
		t.Skip("run by build/dawgs-diff.sh, which sets BLOODTRAIL_DUMP_QUERIES and BLOODTRAIL_DUMP_OUT")
	}
	raw, err := os.ReadFile(in)
	if err != nil {
		t.Fatal(err)
	}
	var queries []dumpedQuery
	for dec := json.NewDecoder(bytes.NewReader(raw)); ; {
		var q dumpedQuery
		if err := dec.Decode(&q); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatalf("%s, entry %d: %v", in, len(queries)+1, err)
		}
		queries = append(queries, q)
	}

	f, err := os.Create(out)
	if err != nil {
		t.Fatal(err)
	}
	w := bufio.NewWriter(f)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	served := 0
	for _, tr := range dumpTranslations(t, queries) {
		if tr.Served {
			served++
		}
		if err := enc.Encode(tr); err != nil {
			t.Fatal(err)
		}
	}
	if err := errors.Join(w.Flush(), f.Close()); err != nil {
		t.Fatal(err)
	}
	t.Logf("%d queries, %d answered by the engine", len(queries), served)
}

func dumpTranslations(t *testing.T, queries []dumpedQuery) []dumpedTranslation {
	t.Helper()
	version, _ := dialect.LinkedDawgsVersion()
	engines := dumpEngines(t, queries)
	out := make([]dumpedTranslation, 0, len(queries))
	for _, q := range queries {
		tr := dumpedTranslation{Dawgs: version, dumpedQuery: q}
		if sql, err := dumpSQL(q, engines[0].engine.snap.Load()); err != nil {
			tr.Err = err.Error()
		} else {
			tr.SQL = sql
		}
		for _, e := range engines {
			tr.Served = tr.Served || e.takesOn(t, q)
		}
		out = append(out, tr)
	}
	return out
}

// dumpSQL is the SQL, and the parameters the translator adds, that PostgreSQL would run for q.
func dumpSQL(q dumpedQuery, view *snapshot.View) (string, error) {
	parsed, err := frontend.ParseCypher(frontend.NewContext(), q.Cypher)
	if err != nil {
		return "", err
	}
	result, err := translateAsPG(context.Background(), parsed, snapshotKindMapper{kinds: view.Kinds()}, int32(view.Base().GraphID), graphtest.TestDialect())
	if err != nil {
		return "", err
	}
	// A string in dawgs v0.8.x and a struct holding one later; both print as their SQL.
	formatted, err := translate.Translated(result)
	if err != nil {
		return "", err
	}
	parameters, err := json.Marshal(result.Parameters)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%+v %s", formatted, parameters), nil
}

type dumpEngine struct {
	engine *Engine
	logs   *strings.Builder
}

// takesOn reports whether the engine answers queries of q's shape.
func (e dumpEngine) takesOn(t *testing.T, q dumpedQuery) (yes bool) {
	t.Helper()
	e.logs.Reset()
	// These engines have no PostgreSQL to read edge properties from. A query that gets as far as
	// asking for them has passed every rule.
	defer func() {
		if recover() != nil {
			yes = true
		}
	}()
	if result, ok := e.engine.TryCypher(context.Background(), nil, q.Cypher, q.Params); ok {
		result.Close()
		return true
	}
	declined := declineReasonAttr.FindAllStringSubmatch(e.logs.String(), -1)
	if len(declined) != 1 || slices.Contains(brokenHarness, declined[0][1]) {
		t.Fatalf("%q declined for %v, which says nothing about the query", q.Cypher, declined)
	}
	return !slices.Contains(refusedByRule, declined[0][1])
}

// dumpEngines returns one engine per small graph. What the engine takes on depends a little on the
// data (a property that holds numbers on one node and text on another, say), so there is a graph
// without properties, one where all are text, and one where they are of every type; each knows
// every kind any query names.
func dumpEngines(t *testing.T, queries []dumpedQuery) []dumpEngine {
	t.Helper()
	names, properties := map[string]bool{}, map[string]bool{}
	for _, q := range queries {
		for _, m := range kindInText.FindAllStringSubmatch(q.Cypher, -1) {
			names[m[1]] = true
		}
		for _, m := range propertyInText.FindAllStringSubmatch(q.Cypher, -1) {
			properties[m[1]] = true
		}
	}
	sorted := make([]string, 0, len(names))
	for name := range names {
		sorted = append(sorted, name)
	}
	sort.Strings(sorted)
	if len(sorted) == 0 {
		t.Fatal("the queries name no kind")
	}
	table := map[snapshot.KindID]string{}
	kinds := make([]snapshot.KindID, len(sorted))
	for i, name := range sorted {
		kinds[i] = snapshot.KindID(i + 1)
		table[kinds[i]] = name
	}
	all := func(value any) map[string]any {
		props := map[string]any{}
		for name := range properties {
			props[name] = value
		}
		return props
	}
	last := kinds[len(kinds)-1]
	edges := []cypherTestEdge{{id: 10, start: 1, end: 2, kind: last}}

	var engines []dumpEngine
	for _, nodes := range [][]cypherTestNode{
		{{id: 1, kinds: kinds[:1]}, {id: 2, kinds: kinds}},
		{{id: 1, kinds: kinds, props: all("x")}, {id: 2, kinds: kinds, props: all("y")}},
		{
			{id: 1, kinds: kinds, props: all("x")}, {id: 2, kinds: kinds, props: all(7)}, {id: 3, kinds: kinds, props: all(1.5)},
			{id: 4, kinds: kinds, props: all(true)}, {id: 5, kinds: kinds, props: all([]any{"x", 1})}, {id: 6, kinds: kinds},
		},
	} {
		logs := &strings.Builder{}
		e := New(pg.NewDriver(size.Gibibyte, nil), nil, Config{
			Enabled: true,
			Dialect: graphtest.TestDialect(),
			Log:     slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		})
		e.snap.Store(snapshot.NewView(buildCypherTestSnapshot(t, table, nodes, edges)))
		engines = append(engines, dumpEngine{e, logs})
	}
	return engines
}

// TestDumpTranslationsTellsServedFromDeclined: the report is only as good as its split between
// queries the engine answers and queries it leaves to PostgreSQL.
func TestDumpTranslationsTellsServedFromDeclined(t *testing.T) {
	cases := []struct {
		query  dumpedQuery
		served bool
	}{
		{dumpedQuery{Cypher: `MATCH (n:User) WHERE n.name = 'x' RETURN n`}, true},
		// Its edge's properties are in PostgreSQL, which these engines do not have.
		{dumpedQuery{Cypher: `MATCH p = (:User)-[:MemberOf*1..]->(:Group) RETURN p`}, true},
		{dumpedQuery{Cypher: `MATCH p = shortestPath((s:User)-[:MemberOf*1..]->(e:Group)) RETURN p`}, true},
		{dumpedQuery{Cypher: `MATCH (n:User) WHERE n.name = $name RETURN n`, Params: map[string]any{"name": "x"}}, false},
		{dumpedQuery{Cypher: `MATCH (n:User) SET n.name = 'y' RETURN n`}, false},
		{dumpedQuery{Cypher: `MATCH (n:User`}, false},
	}
	queries := make([]dumpedQuery, len(cases))
	for i, tc := range cases {
		queries[i] = tc.query
	}
	for i, tr := range dumpTranslations(t, queries) {
		if tr.Served != cases[i].served {
			t.Errorf("%q: served = %v, want %v", tr.Cypher, tr.Served, cases[i].served)
		}
		if parses := cases[i].query.Cypher != `MATCH (n:User`; parses != strings.Contains(strings.ToLower(tr.SQL), "select") {
			t.Errorf("%q: SQL %q, error %q", tr.Cypher, tr.SQL, tr.Err)
		}
	}
}
