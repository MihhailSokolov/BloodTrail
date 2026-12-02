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
	"github.com/specterops/dawgs/drivers/pg/model"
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

// edgeTripleLookup is how one graph's edges are looked up by (start, end,
// kind) (edgeTripleSQL): the unique key's layout, read from the catalog
// (detectEdgeKeyLayout), and the graph's own partition of `edge` -- dawgs
// partitions the table by graph_id, so the partition holds exactly that
// graph's rows -- or "" when it is not known (Engine.edgeTripleLookup).
type edgeTripleLookup struct {
	layout    edgeKeyLayout
	partition string
}

// readsPartition reports whether l's statement reads the graph's partition
// directly, and so binds no graph id.
func (l edgeTripleLookup) readsPartition() bool {
	return l.layout.known() && l.partition != ""
}

// edgeTripleSQL is the statement read-back (readBackEdgeTripleBatch) and a
// served answer's hydration (hydrateEdgeBatch) look edges up by (start, end,
// kind) with, a batch at a time: the triples arrive as three parallel arrays
// (edgeTripleArgs), the properties column is selected only when
// withProperties is set (read-back needs none), and every triple is looked up
// on its own, through the unique key, bounded on all three columns.
//
// Three equalities let PostgreSQL choose the index. A probe's values come
// from the batch, so when it plans the join it estimates `end_id = <batch
// value>` from the column's average, one over its number of distinct
// values, whatever the value turns out to be: no statistics, lagging or
// fresh, tell it that a batch of edges into Domain Users probes a node with
// hundreds of thousands of edges of that kind. It weighs the unique key
// against the (end_id, kind_id) index on averages of about one row each, a
// near tie that small differences between the two decide; when the second
// wins, every triple of a batch into a hub reads the hub's every edge (2.6 s
// a batch on 100,000 Domain Users members, the dominant statement of an
// ingest), and a batch out of a hub is the same through any start-led index.
//
// A join of the batch to the table lets it choose the join, too. The unique
// key returns rows in (start_id, kind_id) order, so PostgreSQL may merge the
// batch into a full scan of it, or hash one side, whenever that is estimated
// cheaper than probing; and a merge or hash join can join rows only by the
// equalities, leaving everything else -- the bound on end_id included -- a
// filter of the join. A batch that repeats one (start_id, kind_id) pair, 500
// triples out of one node or 420 out of two, then compares every triple with
// every edge of that pair: on the 1M-node ingest, 24,999,000 rows removed for
// one fan-out batch early in the run (1.8 s), 7.98 million a worker for a
// batch of post-processing's on about 1.8 million edges (0.8 s), and
// read-backs past their two-minute bound.
//
// So the probe is a LATERAL subquery, which OFFSET 0 keeps PostgreSQL from
// flattening into the join: a subquery that refers to the batch can be
// joined to it only by a nested loop that runs the subquery once a triple,
// whatever the statistics. OFFSET 0 limits nothing, so the rows are still all
// a triple matches. Inside, the condition gives only the unique key a bound
// on all three columns and every other index too little to compete, in a
// form that depends on the key's order and on the indexes dawgs declares
// beside it; both match exactly the rows three equalities do, the columns
// and the batch values being non-null:
//
//   - (start_id, kind_id, end_id), dawgs v0.8.1 and later: equality on the
//     first two columns and a range of one value on the third, `end_id >=
//     v.end_id AND end_id <= v.end_id`. A b-tree bounds a scan by its leading
//     equalities and the range on the column after them, so the unique key
//     starts at the triple and stops at the first entry past it: one descent
//     and at most two entries a probe, into a hub, out of one, or absent. The
//     (end_id, kind_id) index can bound its scan only by the range on its
//     first column, which PostgreSQL estimates at a fixed fraction of the
//     table whatever the statistics, and the (kind_id) index by one equality.
//   - (start_id, end_id, kind_id), dawgs v0.8.0: equality on start_id and a
//     pair of row comparisons on (end_id, kind_id), `>= (v.end_id,
//     v.kind_id)` and `<=`. Plain equalities on two node columns would hand
//     the (end_id, kind_id) and (start_id, kind_id) indexes v0.8.0 declares
//     beside the key an equality and a range of their own, and on averages of
//     about one row the tie would be back. A row comparison is usable only by
//     an index holding its columns in its order: the unique key after
//     start_id, the (end_id, kind_id) index from its first column, the
//     (start_id, kind_id) index not at all. PostgreSQL estimates a row
//     comparison by its first column alone, so on the (end_id, kind_id) index
//     the pair is a range on end_id, while the unique key adds it to its
//     equality on start_id. The scan starts at the triple; PostgreSQL may end
//     a scan on a row comparison only where its first column changes, so it
//     may read on through the same two nodes' edges of other kinds -- a
//     handful, never a hub's.
//
// Two more things keep the plan's estimate, which PostgreSQL compares with
// jit_above_cost before compiling the plan, low -- about 8 a probe on
// ordinary statistics:
//
//   - start_id (the key's first triple column, in every dawgs layout) is
//     bounded by a range of one value beside its equality. When the
//     statistics hold one start, as they do for an ingest whose first
//     edges are all one node's, the equality alone selects the whole table,
//     every probe is estimated at a fixed fraction of it, and the batch at
//     enough to compile (and, for v0.8.0's form, the (end_id, kind_id) index
//     ties with the unique key). The range is estimated at that same fraction
//     whatever the statistics; the b-tree drops it at execution, the equality
//     implying it. That keeps the estimate down, not flat: with one start in
//     the statistics it still grows with the table (on PostgreSQL 18, 4,233
//     a batch at 50,000 edges, 7,815 at 200,000, 25,718 at a million for the
//     v0.8.1+ form; 28,300, 99,921 and 490,518 for v0.8.0's, which
//     compiles), while every probe stays one row and three to four blocks.
//   - The statement reads the graph's own partition, so the probe binds no
//     graph_id. graph_id is the unique key's last column, after the range on
//     end_id, and to bound a scan by it PostgreSQL 18 prices skipping over
//     the end_id values in that range: hundreds to thousands a probe (783 on
//     a test table, 1,913.81 on the benchmark's, both with about 35,000
//     distinct ends), which made the batch compile on every execution. A key whose
//     graph_id comes before a triple column is not used at all
//     (chooseEdgeKeyLayout), so leaving it unbound never costs a bound.
//     Without the partition's name (lookup.partition ""), the probe reads
//     `edge` filtered by graph_id: the same rows, at that estimate. That path
//     is defensive (defaultGraphPartition): the default graph never changes
//     once set, and both callers look its edges up.
//
// A key the engine does not recognize keeps three plain equalities in a
// plain join: with no index known to bound all three columns, probing triple
// by triple could mean one scan of the table a triple, and a hash join one
// scan a batch.
//
// The batch arrives as arrays rather than a VALUES list so that the text
// never depends on the batch, and pgx's statement description cache answers
// every batch after the first; and so that a one-triple batch is planned
// like any other, where PostgreSQL folds a one-row VALUES list into
// constants and weighs the indexes on those constants' statistics instead.
// A join, unlike the IN list it replaced, returns a triple's row once for
// every time the batch repeats the triple; both callers key the rows by
// triple, so a repeat costs a probe and nothing else.
func edgeTripleSQL(lookup edgeTripleLookup, withProperties bool) string {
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
	if !lookup.layout.known() {
		return "SELECT " + qualified("e") + " FROM unnest($2::int8[], $3::int8[], $4::int2[]) AS v(start_id, end_id, kind_id) " +
			"JOIN edge e ON e.graph_id = $1 AND e.start_id = v.start_id AND e.end_id = v.end_id AND e.kind_id = v.kind_id"
	}

	arrays, from := "$2::int8[], $3::int8[], $4::int2[]", "edge p WHERE p.graph_id = $1 AND "
	if lookup.readsPartition() {
		arrays, from = "$1::int8[], $2::int8[], $3::int2[]", pgx.Identifier{lookup.partition}.Sanitize()+" p WHERE "
	}
	first, second, last := lookup.layout[0].name(), lookup.layout[1].name(), lookup.layout[2].name()
	cond := fmt.Sprintf("p.%[1]s = v.%[1]s AND p.%[1]s >= v.%[1]s AND p.%[1]s <= v.%[1]s AND ", first)
	if lookup.layout[2] == edgeKindColumn {
		cond += fmt.Sprintf("(p.%[1]s, p.%[2]s) >= (v.%[1]s, v.%[2]s) AND (p.%[1]s, p.%[2]s) <= (v.%[1]s, v.%[2]s)", second, last)
	} else {
		cond += fmt.Sprintf("p.%[1]s = v.%[1]s AND p.%[2]s >= v.%[2]s AND p.%[2]s <= v.%[2]s", second, last)
	}
	return "SELECT " + qualified("e") + " FROM unnest(" + arrays + ") AS v(start_id, end_id, kind_id) " +
		"CROSS JOIN LATERAL (SELECT " + qualified("p") + " FROM " + from + cond + " OFFSET 0) e"
}

// edgeTripleArgs is edgeTripleSQL's arguments for batch: the graph id unless
// the statement reads the graph's partition, then the batch's starts, ends
// and kinds as three arrays of equal length, element i of each being
// batch[i]'s.
func edgeTripleArgs(lookup edgeTripleLookup, graphID int32, batch []edgeKey) []any {
	starts := make([]int64, len(batch))
	ends := make([]int64, len(batch))
	kinds := make([]int16, len(batch))
	for i, key := range batch {
		starts[i] = int64(key.start)
		ends[i] = int64(key.end)
		kinds[i] = key.kind
	}
	if lookup.readsPartition() {
		return []any{starts, ends, kinds}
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
// predicate or an expression, and whose first three key columns are the
// three triple columns, in any order -- graph_id, which every dawgs layout
// puts last, may come only after them, since the statement leaves it unbound
// when it reads the graph's partition. The zero layout when none qualifies.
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

// edgeTripleLookup is how the engine looks graphID's edges up by triple on
// db (edgeTripleSQL): the unique key's layout (edgeKeyLayout) and, when
// graphID is the driver's default graph -- the one every View mirrors -- that
// graph's own edge partition, named by dawgs' graph model.
func (e *Engine) edgeTripleLookup(ctx context.Context, db planSafeDB, graphID int32) edgeTripleLookup {
	lookup := edgeTripleLookup{layout: e.edgeKeyLayout(ctx, db)}
	if e.pgDriver != nil {
		graphModel, ok := e.pgDriver.DefaultGraph()
		lookup.partition = defaultGraphPartition(graphModel, ok, graphID)
	}
	return lookup
}

// defaultGraphPartition is graphID's edge partition when graphID is the
// driver's default graph (defaultGraph and ok as DefaultGraph returns them),
// and "" otherwise, which sends the lookup to `edge` filtered by graph_id. A
// default graph never changes once set and both callers ask for it, so ""
// is a defensive answer, not a path either takes.
func defaultGraphPartition(defaultGraph model.Graph, ok bool, graphID int32) string {
	if !ok || defaultGraph.ID != graphID {
		return ""
	}
	return defaultGraph.Partitions.Edge.Name
}

// edgeKeyLayout is the `edge` table's unique-key layout, read on db the
// first time an edge lookup by triple needs it (edgeKeyLayoutCache).
func (e *Engine) edgeKeyLayout(ctx context.Context, db planSafeDB) edgeKeyLayout {
	return e.edgeKeys.get(ctx, e.cfg.Log, func(ctx context.Context) (edgeKeyLayout, bool, error) {
		return detectEdgeKeyLayout(ctx, db)
	})
}
