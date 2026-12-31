// SPDX-License-Identifier: Apache-2.0

// gate.go implements the translate-gate -- the last line
// of defense between the in-memory Cypher interpreter (interpret.Plan/
// Execute) and any query the real PostgreSQL-backed dawgs driver would
// refuse to serve.
//
// BloodTrail's in-memory interpreter is a *reimplementation* of a
// meaningful Cypher subset, not a wrapper around dawgs' own translator, so
// nothing already guarantees the two ever agree on which queries are
// servable. A query the interpreter mistakenly accepts but the real
// pg-backed driver would reject -- an unsupported function, a type mismatch
// pgsql's own type-checker would catch, a syntax shape its translator has no
// case for -- must never be served successfully from memory: that would
// silently produce a result PostgreSQL itself would never have returned,
// which is worse than simply delegating and reproducing pg's own rejection.
// translateGateOK closes that gap by asking dawgs' own translator the same
// question a real pg-backed serve would eventually ask, without any
// database round trip.

package engine

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/cypher/models/pgsql"
	"github.com/specterops/dawgs/cypher/models/pgsql/translate"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/drivers/pg/pgutil"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// snapshotKindMapper implements pgsql.KindMapper (cypher/models/pgsql/
// model.go:13-18, dawgs@v0.8.0) over a single snapshot's own KindTable,
// letting translate.Translate resolve every kind name a Cypher query
// references (a node label, a relationship type) to the same database kind
// ids the real pg-backed driver's own KindMapper would produce -- without a
// database round trip, since the snapshot already carries the complete
// global kind table (see KindTable's own doc comment in snapshot/kinds.go).
type snapshotKindMapper struct {
	kinds *snapshot.KindTable

	// unregisteredEdgeKinds are the names MapKinds reports as dawgs' own
	// kind mappers report a kind PostgreSQL does not hold, for dawgs to
	// decide what the query makes of it: the relationship kinds the plan
	// reads as matching no edge (interpret.Query.UnregisteredEdgeKinds).
	unregisteredEdgeKinds []string
}

// MapKinds resolves every name in kinds via kinds.ID, all-or-nothing: if any
// single name is unresolvable, the whole call fails with a wrapped error
// naming every missing kind (never a user-visible message -- it only ever
// drives translateGateOK's bool result, discarded before any query result
// reaches a caller), rather than returning a partial or empty slice.
//
// The empty-slice case matters specifically for the *exclusive* kind
// matcher dawgs' own translator builds from a node label
// (translate/kind.go:12-43's newPGKindIDMatcher, dawgs@v0.8.0): matching an
// empty id slice with postgres' `@>` "contains" operator is trivially true
// of every row, i.e. it would silently match every node in the database
// instead of failing translation -- exactly the "matches everything" trap
// that function's own comment (kind.go:20-27) warns against. Returning
// (nil, non-nil error) instead of (empty, nil) for a wholly-unmappable kind
// list guarantees translateKindMatcher (translate/kind.go:45-56) sees the
// error and returns its own wrapped failure before newPGKindIDMatcher is
// ever reached, so an unknown kind can never degenerate into an unbounded
// match.
//
// A call whose every missing name is in unregisteredEdgeKinds instead fails
// with the linked dawgs' own error for a missing kind, taken from its
// in-memory mapper because v0.x has no type for it: v0.x rejects the query on
// it as on any other, while v1.0 (pgsql.MissingKindsError) translates the
// query with the kinds that remain.
func (m snapshotKindMapper) MapKinds(ctx context.Context, kinds graph.Kinds) ([]int16, error) {
	ids := make([]int16, 0, len(kinds))
	linked := pgutil.NewInMemoryKindMapper()
	var missing []string
	planned := true
	for _, kind := range kinds {
		if id, ok := m.kinds.ID(kind.String()); ok {
			ids = append(ids, int16(id))
			linked.KindToID[kind] = int16(id)
		} else {
			missing = append(missing, kind.String())
			planned = planned && slices.Contains(m.unregisteredEdgeKinds, kind.String())
		}
	}
	switch {
	case len(missing) == 0:
		return ids, nil
	case planned:
		return linked.MapKinds(ctx, kinds)
	default:
		return nil, fmt.Errorf("bloodtrail: unknown kinds: %s", strings.Join(missing, ", "))
	}
}

// AssertKinds always fails. dawgs' translator only calls a KindMapper's
// AssertKinds for CREATE clauses (translate/create.go:278 for node creates,
// :450 for edge creates, dawgs@v0.8.0) -- never for anything this gate is
// asked to check, since BloodTrail's in-memory interpreter only ever plans
// read queries and rejects CREATE/MERGE/DELETE/SET outright before a query
// reaches translateGateOK at all. This method exists solely so
// snapshotKindMapper satisfies pgsql.KindMapper; reaching it at all would
// mean a write clause reached the gate, a bug elsewhere the read-only
// serving path is not supposed to allow -- so it fails loudly
// rather than fabricating an assertion result.
func (m snapshotKindMapper) AssertKinds(context.Context, graph.Kinds) ([]int16, error) {
	return nil, errors.New("bloodtrail: kind assertion during read serving")
}

// translateGateOK reports whether q would also translate successfully
// through dawgs' own PostgreSQL translator (translate.Translate, cypher/
// models/pgsql/translate/translator.go:848, dawgs@v0.8.0), discarding the
// translate.Result itself -- the gate only needs a yes/no answer, never the
// generated SQL. parameters is always nil: BloodTrail never serves
// parameterized queries from memory, so there is nothing to bind.
//
// Any error from translate.Translate -- including one produced by this
// gate's own snapshotKindMapper for a kind name the snapshot has never seen
// -- is treated as a translation failure (false). A panic inside
// translate.Translate is recovered and also treated as false: the dawgs
// translator is not guaranteed panic-free over every malformed or unusual
// input tree, and a panic during a gate check must never propagate out and
// take down the query-serving path the same way an ordinary translation
// error would not.
func translateGateOK(ctx context.Context, q *cypher.RegularQuery, snap *snapshot.View, d dialect.Dialect) bool {
	_, ok := translateGate(ctx, q, snap, d)
	return ok
}

// translateGate is translateGateOK that also hands back the translation, for
// a caller that needs to know what PostgreSQL will do with it (see
// harnessSemantics). q is Cypher text and d the dialect the engine serves:
// it translates with the options the pg driver of d translates Cypher text
// with (textTranslationOptions), since the optimizer is what picks a
// shortest-path harness and, under dialect.V1, can name a column
// (translatedColumnNames).
func translateGate(ctx context.Context, q *cypher.RegularQuery, snap *snapshot.View, d dialect.Dialect) (result translate.Result, ok bool) {
	// translateAsPG recovers a panic in the translator; this covers reading
	// snap.
	defer func() {
		if recover() != nil {
			result, ok = translate.Result{}, false
		}
	}()

	result, err := translateAsPG(ctx, q, snapshotKindMapper{kinds: snap.Kinds()}, int32(snap.Base().GraphID), d)
	return result, err == nil
}

// translateAsPG translates q, Cypher text, through dawgs' own translator with
// the options the pg driver of d translates Cypher text with
// (textTranslationOptions), never binding parameters. A panic inside the
// translator comes back as an error.
func translateAsPG(ctx context.Context, q *cypher.RegularQuery, mapper pgsql.KindMapper, graphID int32, d dialect.Dialect) (translate.Result, error) {
	return translateWithOptions(ctx, q, mapper, graphID, textTranslationOptions(d))
}

// translateWithOptions is translateAsPG with the options already chosen, so
// that a caller who also keys on them (gateCache) translates with exactly
// the options it keyed on.
func translateWithOptions(ctx context.Context, q *cypher.RegularQuery, mapper pgsql.KindMapper, graphID int32, options translate.Options) (result translate.Result, err error) {
	defer func() {
		if r := recover(); r != nil {
			result, err = translate.Result{}, fmt.Errorf("bloodtrail: translator panic: %v", r)
		}
	}()

	return translate.TranslateWithOptions(ctx, q, mapper, nil, graphID, options)
}

// optimizedTranslationEnabled reads the pg driver's optimizer setting. It is
// a variable only so that a test can count and steer the reads.
var optimizedTranslationEnabled = pg.OptimizedTranslationEnabled

// textTranslationOptions is what the pg driver of dialect d translates
// Cypher text (transaction.Query) with. Every caller of translateAsPG
// translates Cypher text: TryCypher the text handed to
// wrappedTransaction.Query, which is what reaches the pg driver's Query on
// a decline, and the startup self-check its constant probe texts. No builder
// query is translated here: the builder serving paths (serve_builder.go,
// TryAllShortestPaths) translate nothing.
//
//   - dialect.V1 (dawgs v1.0.0, v1.0.2): transaction.Query translates with
//     the optimizer on, whatever pg.SetOptimizedTranslation says. v1.0.0
//     calls translate.Translate, which uses translate.DefaultOptions; v1.0.2
//     calls TranslateWithOptions on DefaultOptions, varying only
//     DisableBudgetedAllShortestPaths (set in an explicit transaction below
//     REPEATABLE READ, where TryCypher declines every shortest path,
//     shortestPathTxStable). A traversal policy's
//     TranslateWithProductionOptions optimizes too. The setting reaches only
//     builder queries (drivers/pg/compiler.go).
//   - dialect.Legacy (dawgs v0.8.0 to v0.9.3): transaction.Query compiles
//     through SchemaManager.compileText, which follows
//     pg.OptimizedTranslationEnabled, so this does too.
//   - Unknown has no rules and serves nothing; it gets Legacy's choice.
//
// The setting is read once per call, and not at all under dialect.V1.
func textTranslationOptions(d dialect.Dialect) translate.Options {
	return textTranslationOptionsFor(d, d != dialect.V1 && optimizedTranslationEnabled())
}

// textTranslationOptionsFor is textTranslationOptions for a given reading of
// the pg driver's optimizer setting, which dialect.V1 ignores.
func textTranslationOptionsFor(d dialect.Dialect, optimized bool) translate.Options {
	if d == dialect.V1 {
		return translate.DefaultOptions()
	}
	options := translate.Options{OptimizerMode: translate.OptimizerDisabled}
	if optimized {
		options.OptimizerMode = translate.OptimizerEnabled
	}
	return options
}

// allShortestSemantics is how PostgreSQL resolves a query's allShortestPaths()
// patterns, read off the harness calls in its translation.
type allShortestSemantics int

const (
	// allShortestNone: the translation calls no asp harness.
	allShortestNone allShortestSemantics = iota
	// allShortestOverall: every asp harness returns at the first depth where
	// any root reaches any terminal (traverse.ModeAll).
	allShortestOverall
	// allShortestPerPair: every asp harness resolves each root/terminal pair
	// at its own depth (traverse.ModeAllPerPair).
	allShortestPerPair
	// allShortestMixed: the query has harnesses of both kinds.
	allShortestMixed
	// allShortestUnknown: the query calls an all-shortest-paths function
	// whose answer the engine does not reproduce (dialect.V1 only).
	allShortestUnknown
)

// harnessSemantics classifies every all-shortest-paths function call in
// stmt under d's rules. The same function name can mean different answers
// in different dialects (S5 below), so d decides, never the name alone.
//
// dialect.Legacy (dawgs v0.x): bidirectional_asp_harness resolves pairs one
// by one exactly when its eighth argument, the pair filter, is non-empty
// (use_pair_filter in drivers/pg/query/sql/schema_up.sql, dawgs v0.8.0); the
// translator passes that argument only when it builds a pair filter
// (boundEndpointFilterParameters, translate/expansion.go).
// unidirectional_asp_harness and a filterless bidirectional_asp_harness both
// stop at the query's first satisfied depth. No other name is classified.
//
// dialect.V1 (dawgs v1.0). Which functions v1.0.0's and v1.0.2's translators
// emit was read off every query the engine served under dawgs v0.9.3 in a
// corpus of the Cypher BloodTrail and DAWGS carry (65 allShortestPaths and 83
// shortestPath queries); each function's answer was then pinned by running
// PostgreSQL on fixtures whose pairs sit at different distances (r0/r4/r6/r7
// -> t9 at 3/2/1/1 hops; a0/a1 -> z0/z1 at 1/2/4/2 hops with a z0 -> z1
// edge), in autocommit (how BloodHound reads), in an explicit REPEATABLE READ
// transaction, and in an explicit READ COMMITTED one:
//
//	function (shapes it is emitted for)     v1.0.0          v1.0.2          READ COMMITTED
//	unidirectional_asp_harness_v2           per pair        per pair        refused
//	  (unbounded: kind-only, one-sided
//	  property or id, and both sides
//	  bound, on v1.0.2 only otherwise than
//	  by an equality or IN on each)
//	unidirectional_asp_harness (S5)         per pair        per pair        refused
//	  (bounded *1..n; v0.x's SQL text,
//	  v1.0's body)
//	all_shortest_paths_dag_v2               not emitted     per pair        not emitted
//	  (v1.0.2, autocommit/REPEATABLE READ:
//	  an equality or IN on a property or
//	  id on both sides, bounded or not)
//	bidirectional_asp_harness               see below       see below       refused
//	  (bounded, both sides bound; on
//	  v1.0.2 outside READ COMMITTED only
//	  when a side is bound otherwise:
//	  STARTS WITH, s <> t, an earlier MATCH)
//	all_shortest_paths_dag                  not probed      not emitted     refused
//	  (v1.0.0: bounded, an id on each
//	  side; v1.0.2: READ COMMITTED only)
//	any other all_shortest_paths_* name     never seen translated; declined
//
// Per pair means traverse.ModeAllPerPair's answer: every shortest path of
// every pair, each at its own length (unidirectional_asp_harness no longer
// exits at the first satisfied depth but records resolved pairs in
// dawgs_asp_resolved_v2 and keeps expanding). REPEATABLE READ answered
// exactly as autocommit for every shape. An explicit transaction below
// REPEATABLE READ is READ ONLY under v1.0, and every shortest-path function
// creates temporary tables, so PostgreSQL refuses every shortestPath and
// allShortestPaths query there (SQLSTATE 25006); TryCypher declines those
// before it gets here (shortestPathTxStable). shortestPath's functions
// (unidirectional_sp_harness_v2, unidirectional_sp_harness,
// bidirectional_sp_harness) still answer one path per pair, as under v0.x.
//
// bidirectional_asp_harness's body is v0.x's (byte for byte the same in
// v1.0.0 and v1.0.2), and resolves pairs one by one, but both translators
// assemble each returned path with ordered_edge_ids_to_path from the Cypher
// start node: when the translator walks the pattern from its end
// (the more selective side), a path of more than one hop comes back in
// end-first order, ordered_edge_ids_to_path yields NULL, and PostgreSQL's
// answer silently loses it. Only a call whose depth bound is a literal 1 is
// classified (every answer is then one hop, and per pair and overall
// coincide); any other is allShortestUnknown, as is all_shortest_paths_dag
// and every all-shortest-paths name the table does not list, so the query
// declines.
//
// Any other dialect has no rules here and gets allShortestUnknown, so a new
// dialect never inherits V1's by default.
//
// The gate tests (TestTranslateGateAllShortestSemantics,
// TestHarnessSemanticsRules) pin the names and rules, and the integration
// suites (TestShortestPathLevelParity, TestV1AllShortestPathsServedAndMatch)
// the answers against PostgreSQL.
func harnessSemantics(stmt pgsql.Statement, d dialect.Dialect) allShortestSemantics {
	semantics := allShortestNone
	note := func(s allShortestSemantics) {
		switch {
		case semantics == allShortestUnknown || s == allShortestUnknown:
			semantics = allShortestUnknown
		case semantics == allShortestNone || semantics == s:
			semantics = s
		default:
			semantics = allShortestMixed
		}
	}

	if d != dialect.Legacy && d != dialect.V1 {
		// A dialect without rules of its own here must not inherit another's.
		return allShortestUnknown
	}

	for _, call := range functionCalls(stmt) {
		if d == dialect.Legacy {
			switch call.Function {
			case pgsql.FunctionUnidirectionalASPHarness:
				note(allShortestOverall)
			case pgsql.FunctionBidirectionalASPHarness:
				if len(call.Parameters) >= 8 && nonEmptyTextArgument(call.Parameters[7]) {
					note(allShortestPerPair)
				} else {
					note(allShortestOverall)
				}
			}
			continue
		}

		switch name := string(call.Function); {
		case name == "unidirectional_asp_harness", name == "unidirectional_asp_harness_v2", name == "all_shortest_paths_dag_v2":
			note(allShortestPerPair)
		case name == "bidirectional_asp_harness":
			if len(call.Parameters) >= 5 && isIntegerLiteral(call.Parameters[4], 1) {
				note(allShortestPerPair)
			} else {
				note(allShortestUnknown)
			}
		case strings.Contains(name, "_asp_"), strings.HasPrefix(name, "all_shortest_paths"):
			note(allShortestUnknown)
		}
	}
	return semantics
}

// functionCalls collects every pgsql.FunctionCall in node.
func functionCalls(node pgsql.SyntaxNode) []pgsql.FunctionCall {
	var calls []pgsql.FunctionCall
	walkStatement(node, func(v reflect.Value) {
		if v.Type() == functionCallType {
			calls = append(calls, v.Interface().(pgsql.FunctionCall))
		}
	})
	return calls
}

// walkStatement calls visit on every struct and slice in node, outermost
// first. It walks the tree by reflection because dawgs' own walk.PgSQL stops
// at the first node type its cursor does not know, and the harness sits right
// behind one: shortestPathSearchCTE selects `*` (pgsql.Wildcard) from the
// harness call. Of a future (a pattern predicate, translated after the
// expression around it) only the node it stands for is walked, as only that
// is written into the SQL.
func walkStatement(node pgsql.SyntaxNode, visit func(reflect.Value)) {
	seen := map[uintptr]bool{}
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		switch v.Kind() {
		case reflect.Interface:
			if !v.IsNil() {
				walk(v.Elem())
			}
		case reflect.Pointer:
			if v.IsNil() || seen[v.Pointer()] {
				return
			}
			seen[v.Pointer()] = true
			walk(v.Elem())
		case reflect.Struct:
			if v.Type().Implements(futureType) {
				walk(reflect.ValueOf(v.Interface().(pgsql.SyntaxNodeFuture).Unwrap()))
				return
			}
			visit(v)
			for i := 0; i < v.NumField(); i++ {
				if v.Type().Field(i).IsExported() {
					walk(v.Field(i))
				}
			}
		case reflect.Slice, reflect.Array:
			visit(v)
			for i := 0; i < v.Len(); i++ {
				walk(v.Index(i))
			}
		case reflect.Map:
			iter := v.MapRange()
			for iter.Next() {
				walk(iter.Value())
			}
		}
	}
	walk(reflect.ValueOf(node))
}

var futureType = reflect.TypeOf((*pgsql.SyntaxNodeFuture)(nil)).Elem()

// nonEmptyTextArgument reports whether expr is a string literal (possibly
// wrapped in a type cast) with at least one character.
func nonEmptyTextArgument(expr pgsql.Expression) bool {
	switch typed := expr.(type) {
	case pgsql.TypeCast:
		return nonEmptyTextArgument(typed.Expression)
	case *pgsql.TypeCast:
		return nonEmptyTextArgument(typed.Expression)
	case pgsql.Literal:
		text, isText := typed.Value.(string)
		return isText && text != ""
	case *pgsql.Literal:
		text, isText := typed.Value.(string)
		return isText && text != ""
	}
	return false
}

// isIntegerLiteral reports whether expr is the integer literal want
// (possibly wrapped in a type cast).
func isIntegerLiteral(expr pgsql.Expression, want int64) bool {
	var value any
	switch typed := expr.(type) {
	case pgsql.TypeCast:
		return isIntegerLiteral(typed.Expression, want)
	case *pgsql.TypeCast:
		return isIntegerLiteral(typed.Expression, want)
	case pgsql.Literal:
		value = typed.Value
	case *pgsql.Literal:
		value = typed.Value
	default:
		return false
	}
	switch n := value.(type) {
	case int:
		return int64(n) == want
	case int16:
		return int64(n) == want
	case int32:
		return int64(n) == want
	case int64:
		return n == want
	}
	return false
}
