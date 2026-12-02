// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
)

// edgeTripleColumn is one of the three `edge` columns an edge triple names.
type edgeTripleColumn uint8

const (
	edgeStartColumn edgeTripleColumn = iota + 1
	edgeKindColumn
	edgeEndColumn
)

// name is the column's name in the `edge` table. Every name is a literal of
// this package, so edgeTripleSQL interpolates it.
func (c edgeTripleColumn) name() string {
	switch c {
	case edgeStartColumn:
		return "start_id"
	case edgeKindColumn:
		return "kind_id"
	case edgeEndColumn:
		return "end_id"
	}
	return ""
}

// edgeKeyLayout is the order in which the `edge` table's unique key holds
// the three triple columns, read from the catalog (detectEdgeKeyLayout):
// dawgs v0.8.1 and later declare (start_id, kind_id, end_id, graph_id)
// include (id), dawgs v0.8.0 (start_id, end_id, kind_id, graph_id). The zero
// value is "unknown", for which edgeTripleSQL keeps three plain equalities.
type edgeKeyLayout [3]edgeTripleColumn

// known reports whether l names each triple column exactly once.
func (l edgeKeyLayout) known() bool {
	var seen [edgeEndColumn + 1]bool
	for _, c := range l {
		if c < edgeStartColumn || c > edgeEndColumn || seen[c] {
			return false
		}
		seen[c] = true
	}
	return true
}

// edgeTripleSQL is the statement read-back (readBackEdgeTripleBatch) and a
// served answer's hydration (hydrateEdgeBatch) look edges up by (start, end,
// kind) with, a batch at a time: the triples arrive as three parallel arrays
// (edgeTripleArgs) and are joined to the `edge` table, the properties column
// selected only when withProperties is set (read-back needs none).
//
// The join condition is the point. A probe's values come from the batch, so
// when PostgreSQL plans the join it estimates `end_id = <batch value>` from
// the column's average, one over its number of distinct values, whatever the
// value turns out to be: no statistics, lagging or fresh, tell it that a
// batch of edges into Domain Users probes a node with hundreds of thousands
// of edges of that kind. Asked for three equalities, it then weighs the
// unique key against the (end_id, kind_id) index on averages of about one
// row each, a near tie that small differences between the two decide; when
// the second wins, every triple of a batch into a hub reads the hub's every
// edge (2.6 s a batch on 100,000 Domain Users members, the dominant
// statement of an ingest), and a batch out of a hub (an OU's Contains
// edges) is the same through any start-led index.
//
// So the condition gives only the unique key something to bound its scan
// with on all three columns, and every other index too little to compete.
// A b-tree bounds a scan by its leading equalities and the range on the
// column after them, and PostgreSQL estimates a range whose ends come from
// the batch at a ninth of the table, whatever the statistics; both forms
// below match exactly the rows three equalities do, the columns and the
// batch values being non-null. Which form depends on the unique key's
// order, read from the catalog (detectEdgeKeyLayout), and on the indexes
// dawgs declares beside it:
//
//   - (start_id, kind_id, end_id), dawgs v0.8.1 and later: equality on the
//     first two columns and a range of one value on the third, `end_id >=
//     v.end_id AND end_id <= v.end_id`. The unique key starts at the triple
//     and stops at the first entry past it: one descent and at most two
//     entries a probe, into a hub, out of one, or absent. The (end_id,
//     kind_id) index can bound its scan only by the range on its first
//     column, a ninth of the table a probe, and the (kind_id) index by one
//     equality.
//   - (start_id, end_id, kind_id), dawgs v0.8.0: equality on start_id and a
//     pair of row comparisons on (end_id, kind_id), `>= (v.end_id, v.kind_id)`
//     and `<=`. Plain equalities on two node columns would hand the (end_id,
//     kind_id) and (start_id, kind_id) indexes v0.8.0 declares beside the key
//     an equality and a range of their own, and on averages of about one row
//     the tie would be back. A row comparison is usable only by an index
//     holding its columns in its order: the unique key after start_id, the
//     (end_id, kind_id) index from its first column, the (start_id, kind_id)
//     index not at all (start_id alone, nine times the unique key's estimate).
//     PostgreSQL estimates a row comparison by its first column alone, so on
//     the (end_id, kind_id) index the pair is a range on end_id, a ninth of
//     the table a probe, while the unique key adds it to its equality on
//     start_id. The scan starts at the triple; PostgreSQL may end a scan on a
//     row comparison only where its first column changes, so it may read on
//     through the same two nodes' edges of other kinds -- a handful, never a
//     hub's. With one equality to estimate by instead of two, the probe looks
//     dearer than in the form above, enough that on a table never analyzed
//     PostgreSQL would rather hash the batch on start_id and scan the whole
//     table, and a batch out of one node then compares each of that node's
//     edges with every triple of the batch. So this form probes from a LATERAL
//     subquery that OFFSET 0 keeps PostgreSQL from flattening into the join: a
//     subquery that refers to the batch can only be joined to it by a nested
//     loop, one probe a triple. OFFSET 0 limits nothing, so the rows are still
//     all a triple matches.
//
// Either way the unique key wins on estimates alone, and a batch's plan
// stays cheap enough (about 8 a probe, at most about 20 in the second form)
// that PostgreSQL never JIT-compiles it.
//
// The batch arrives as arrays rather than a VALUES list so that the text
// never depends on the batch, and pgx's statement description cache answers
// every batch after the first; and so that a one-triple batch is planned
// like any other, where PostgreSQL folds a one-row VALUES list into
// constants and weighs the indexes on those constants' statistics instead.
// A join, unlike the IN list it replaced, returns a triple's row once for
// every time the batch repeats the triple; both callers key the rows by
// triple, so a repeat costs a probe and nothing else.
func edgeTripleSQL(layout edgeKeyLayout, withProperties bool) string {
	columns := []string{"id", "start_id", "end_id", "kind_id"}
	if withProperties {
		columns = append(columns, "properties")
	}
	qualified := func(alias string) string {
		out := make([]string, len(columns))
		for i, column := range columns {
			out[i] = alias + "." + column
		}
		return strings.Join(out, ", ")
	}
	selectFrom := "SELECT " + qualified("e") + " FROM unnest($2::int8[], $3::int8[], $4::int2[]) AS v(start_id, end_id, kind_id) "

	if !layout.known() {
		return selectFrom + "JOIN edge e ON e.graph_id = $1 AND e.start_id = v.start_id AND e.end_id = v.end_id AND e.kind_id = v.kind_id"
	}
	first, second, last := layout[0].name(), layout[1].name(), layout[2].name()
	if layout[2] != edgeKindColumn {
		return selectFrom + fmt.Sprintf("JOIN edge e ON e.graph_id = $1 AND e.%[1]s = v.%[1]s AND e.%[2]s = v.%[2]s AND e.%[3]s >= v.%[3]s AND e.%[3]s <= v.%[3]s",
			first, second, last)
	}
	return selectFrom + "CROSS JOIN LATERAL (SELECT " + qualified("edge") + " FROM edge WHERE edge.graph_id = $1 AND " +
		fmt.Sprintf("edge.%[1]s = v.%[1]s AND (edge.%[2]s, edge.%[3]s) >= (v.%[2]s, v.%[3]s) AND (edge.%[2]s, edge.%[3]s) <= (v.%[2]s, v.%[3]s)",
			first, second, last) +
		" OFFSET 0) e"
}

// edgeTripleArgs is edgeTripleSQL's arguments for batch: the graph id, then
// the batch's starts, ends and kinds as three arrays of equal length,
// element i of each being batch[i]'s.
func edgeTripleArgs(graphID int32, batch []edgeKey) []any {
	starts := make([]int64, len(batch))
	ends := make([]int64, len(batch))
	kinds := make([]int16, len(batch))
	for i, key := range batch {
		starts[i] = int64(key.start)
		ends[i] = int64(key.end)
		kinds[i] = key.kind
	}
	return []any{graphID, starts, ends, kinds}
}

// edgeIndexCatalogQuery lists the indexes of the `edge` table the engine's
// unqualified statements read -- dawgs' partitioned parent, whose indexes
// every graph's partition carries -- with each index's key columns in key
// order (INCLUDE columns left out; an expression column is the empty
// string).
const edgeIndexCatalogQuery = `SELECT c.relname, i.indisunique, i.indisvalid, i.indpred IS NOT NULL, i.indexprs IS NOT NULL,
       ARRAY(SELECT coalesce(a.attname::text, '')
               FROM unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
               LEFT JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
              WHERE k.ord <= i.indnkeyatts
              ORDER BY k.ord)
  FROM pg_index i
  JOIN pg_class c ON c.oid = i.indexrelid
 WHERE i.indrelid = to_regclass('edge')`

// edgeIndexInfo is one row of edgeIndexCatalogQuery.
type edgeIndexInfo struct {
	name                 string
	unique, valid        bool
	partial, expressions bool
	keyColumns           []string
}

// detectEdgeKeyLayout reads the `edge` table's indexes on db and returns
// the unique key's layout (chooseEdgeKeyLayout). found is false when the
// catalog holds no `edge` table yet, so that the caller asks again.
func detectEdgeKeyLayout(ctx context.Context, db planSafeDB) (layout edgeKeyLayout, found bool, err error) {
	rows, err := db.Query(ctx, edgeIndexCatalogQuery)
	if err != nil {
		return edgeKeyLayout{}, false, fmt.Errorf("engine: read the edge table's indexes: %w", err)
	}
	indexes, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (edgeIndexInfo, error) {
		var info edgeIndexInfo
		err := row.Scan(&info.name, &info.unique, &info.valid, &info.partial, &info.expressions, &info.keyColumns)
		return info, err
	})
	if err != nil {
		return edgeKeyLayout{}, false, fmt.Errorf("engine: read the edge table's indexes: %w", err)
	}
	if len(indexes) == 0 {
		return edgeKeyLayout{}, false, nil
	}
	return chooseEdgeKeyLayout(indexes), true, nil
}

// chooseEdgeKeyLayout returns the layout of the first index, by name, that
// edgeTripleSQL's condition can bound exactly: unique, valid, without a
// predicate or an expression, and whose key, up to its last triple column,
// holds nothing but the three triple columns and graph_id (which the
// statement binds by equality too). The zero layout when none qualifies.
func chooseEdgeKeyLayout(indexes []edgeIndexInfo) edgeKeyLayout {
	sorted := slices.Clone(indexes)
	slices.SortFunc(sorted, func(a, b edgeIndexInfo) int { return strings.Compare(a.name, b.name) })
	for _, index := range sorted {
		if !index.unique || !index.valid || index.partial || index.expressions {
			continue
		}
		if layout, ok := uniqueKeyLayout(index.keyColumns); ok {
			return layout
		}
	}
	return edgeKeyLayout{}
}

// uniqueKeyLayout is chooseEdgeKeyLayout's column rule for one index.
func uniqueKeyLayout(columns []string) (edgeKeyLayout, bool) {
	var layout edgeKeyLayout
	n := 0
	for _, column := range columns {
		var c edgeTripleColumn
		switch column {
		case "start_id":
			c = edgeStartColumn
		case "kind_id":
			c = edgeKindColumn
		case "end_id":
			c = edgeEndColumn
		case "graph_id":
			continue
		default:
			return edgeKeyLayout{}, false
		}
		if slices.Contains(layout[:n], c) {
			return edgeKeyLayout{}, false
		}
		layout[n] = c
		n++
		if n == len(layout) {
			return layout, true
		}
	}
	return edgeKeyLayout{}, false
}

// edgeKeyLayoutCache holds the layout an engine read (Engine.edgeKeyLayout).
// A layout read from a catalog that holds the `edge` table is kept for the
// engine's life, usable or not: the unique key changes only when dawgs
// asserts another version's schema, which a BloodHound upgrade does at
// startup. A read that failed, or found no `edge` table yet, is asked again
// by the next caller, which in the meantime gets the zero layout: the
// statement's fallback form, as correct as any other, and possibly slower.
type edgeKeyLayoutCache struct {
	layout atomic.Pointer[edgeKeyLayout]

	// warnedRead and warnedLayout make each of get's two warnings one log
	// line for the process, however often it applies.
	warnedRead, warnedLayout atomic.Bool
}

// get returns the cached layout, or reads it through detect. A failed read
// is logged at Warn once, unless ctx ended it; so is a layout edgeTripleSQL
// cannot use. Neither is an error for the caller.
func (c *edgeKeyLayoutCache) get(ctx context.Context, log *slog.Logger, detect func(context.Context) (edgeKeyLayout, bool, error)) edgeKeyLayout {
	if layout := c.layout.Load(); layout != nil {
		return *layout
	}
	layout, found, err := detect(ctx)
	if err != nil {
		if ctx.Err() == nil && log != nil && c.warnedRead.CompareAndSwap(false, true) {
			log.Warn("bloodtrail: the edge table's unique key could not be read from the catalog",
				slog.String("consequence", "edge lookups by (start, end, kind) use plain equalities until it can, which PostgreSQL may answer by reading a hub's every edge per triple"),
				slog.Any("error", err),
			)
		}
		return edgeKeyLayout{}
	}
	if !found {
		return edgeKeyLayout{}
	}
	c.layout.Store(&layout)
	if !layout.known() && log != nil && c.warnedLayout.CompareAndSwap(false, true) {
		log.Warn("bloodtrail: the edge table has no unique key on the three triple columns that read-back can bound its lookups by",
			slog.String("consequence", "edge lookups by (start, end, kind) use plain equalities, which PostgreSQL may answer by reading a hub's every edge per triple"),
		)
	}
	return layout
}

// edgeKeyLayout is the `edge` table's unique-key layout, read on db the
// first time an edge lookup by triple needs it (edgeKeyLayoutCache).
func (e *Engine) edgeKeyLayout(ctx context.Context, db planSafeDB) edgeKeyLayout {
	return e.edgeKeys.get(ctx, e.cfg.Log, func(ctx context.Context) (edgeKeyLayout, bool, error) {
		return detectEdgeKeyLayout(ctx, db)
	})
}
