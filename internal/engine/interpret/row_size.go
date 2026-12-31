// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"unsafe"

	"github.com/specterops/dawgs/cypher/models/cypher"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/traverse"
)

// row_size.go is how the work meter sees the size of what a query holds. A
// query's text decides how wide its rows are -- every pattern step, RETURN
// column, aggregate and WITH item adds a binding to each -- so the number of
// rows alone says nothing about the memory they take or the work it is to
// copy and read them.

// LiveRowBytes is the size of one live row of Budgets.MaxLiveRows: a budget
// of n live rows holds at most n rows and at most n * LiveRowBytes bytes of
// them. It is sized so that a row of a one- or two-step pattern fits, its
// named path and a trail of dawgs v0.x's 15-hop cap included, and so is
// charged as one row and no more. What an operator keeps per row on top of
// the row itself (a slice element, a short hash key and its map entry) fits
// in the rest of the kibibyte; whatever a query's text can make larger than
// that is charged where it is built.
const LiveRowBytes = 1024

// copyBytesPerUnit is how many bytes of a row past LiveRowBytes cost one work
// unit to produce.
const copyBytesPerUnit = 128

const (
	rowStructBytes   = int64(unsafe.Sizeof(Row{})) + 8 // and the slice element pointing at it
	nodeBindingBytes = int64(unsafe.Sizeof(nodeBinding{}))
	edgeBindingBytes = int64(unsafe.Sizeof(edgeBinding{}))
	anyBindingBytes  = int64(unsafe.Sizeof(anyBinding{}))
	usedEdgeBytes    = int64(unsafe.Sizeof(patternEdge{}))
	pathValBytes     = int64(unsafe.Sizeof(PathVal{}))
	edgeRefBytes     = int64(unsafe.Sizeof(EdgeRef{}))
	outValBytes      = int64(unsafe.Sizeof(OutVal{}))
	anyBytes         = int64(unsafe.Sizeof(any(nil)))
	sliceBytes       = int64(unsafe.Sizeof([]any(nil)))
	trailFrameBytes  = int64(unsafe.Sizeof(trailFrame{}))
	pathHopBytes     = 4 + edgeRefBytes // a node and an edge

	// mapEntryBytes is what an entry of a map takes beside the text of its
	// string key, and idEntryBytes one of a set of ids. A map keeps between
	// half and seven eighths of its slots filled.
	mapEntryBytes = 56
	idEntryBytes  = 36

	// idSetBytes is what an id set takes before its first entries.
	idSetBytes = 160
)

// rowSize is the size of a set of rows: how many, and the bytes they hold.
type rowSize struct {
	rows  int
	bytes int64
}

func (s *rowSize) add(o rowSize) {
	s.rows += o.rows
	s.bytes += o.bytes
}

// sizeOf is the size of a set of rows an operator was handed or got back.
// Every producer leaves the set it returns as the one last observed, whose
// size the meter has: reading the rows again would only bring them back into
// the cache. A set that was not observed has another number of rows, since
// holding a set leaves none observed, and is measured.
func (m *workMeter) sizeOf(rows []*Row) rowSize {
	if len(rows) == m.live.rows {
		return m.live
	}
	return sizeOfRows(rows)
}

func sizeOfRows(rows []*Row) rowSize {
	size := rowSize{rows: len(rows)}
	for _, r := range rows {
		size.bytes += rowBytes(r)
	}
	return size
}

// rowBytes is what r keeps alive: its binding slices and the paths and values
// bound in it. Three things are not counted here. Symbol names belong to the
// query. An id set (collectAggregate) is shared by every row it is carried
// into, and is held once when it is built. The trail edges and path hops of a
// trail of deepTrailHops or more are held as trail rows when a walk emits the
// row (chargeTrailRow), and a clone shares the edges.
func rowBytes(r *Row) int64 {
	n := rowStructBytes +
		int64(cap(r.nodes))*nodeBindingBytes +
		int64(cap(r.edges))*edgeBindingBytes +
		int64(cap(r.paths)+cap(r.scalars))*anyBindingBytes +
		int64(cap(r.usedEdges))*usedEdgeBytes +
		int64(len(r.trailEdges)%deepTrailHops)*usedEdgeBytes
	if len(r.paths) > 0 {
		n += pathBindingBytes(r)
	}
	for i := range r.scalars {
		n += ValueBytes(r.scalars[i].val)
	}
	return n
}

// pathBindingBytes is what r's paths hold, less what its trail rows already
// stand for: every hop of a deep trail once in the segment its walk bound and
// once in the path assembled from it.
func pathBindingBytes(r *Row) int64 {
	var n, hops int64
	for i := range r.paths {
		if pv, ok := r.paths[i].val.(*PathVal); ok && pv != nil {
			n += pathValBytes + 4
			hops += int64(cap(pv.Edges))
		}
	}
	held := 2 * deepTrailHops * trailDepthUnits(len(r.trailEdges))
	return n + max(0, hops-held)*pathHopBytes
}

// pathBytes is what a path holds, or a copy of it.
func pathBytes(pv *PathVal) int64 {
	if pv == nil {
		return 0
	}
	return pathValBytes + int64(len(pv.Nodes))*4 + int64(len(pv.Edges))*edgeRefBytes
}

// densePathBytes is what one path of a shortest-path search takes, as
// traverse charges it (shortestPathBytes).
func densePathBytes(p traverse.Path) int64 {
	return 48 + 12*int64(len(p.Nodes))
}

// ValueBytes is what a value of this package's post-JSON value model holds
// beside the interface it is kept in.
func ValueBytes(v any) int64 {
	switch val := v.(type) {
	case nil, bool, idSet:
		return 0
	case string:
		return 16 + int64(len(val))
	case []any:
		n := sliceBytes + int64(cap(val))*anyBytes
		for _, el := range val {
			n += ValueBytes(el)
		}
		return n
	case map[string]any:
		n := int64(48)
		for k, el := range val {
			n += mapEntryBytes + anyBytes + int64(len(k)) + ValueBytes(el)
		}
		return n
	default: // a boxed number
		return 8
	}
}

// outRowBytes is what a projected row holds. A path is counted in every
// column that returns it: the answer built from the row copies it for each.
func outRowBytes(row []OutVal) int64 {
	n := sliceBytes + int64(cap(row))*outValBytes
	for i := range row {
		if v := &row[i]; v.Kind == OutPath {
			n += pathBytes(v.Path)
		} else if v.Scalar != nil {
			n += ValueBytes(v.Scalar)
		}
	}
	return n
}

// Bytes is what rs's rows hold.
func (rs *ResultSet) Bytes() int64 {
	var n int64
	for _, row := range rs.Rows {
		n += outRowBytes(row)
	}
	return n
}

// exprSize is the size of an expression: how many parts evaluating it can
// visit, the elements of a list included.
func exprSize(expr cypher.Expression) int {
	size := 0
	if expr != nil {
		visit(expr, func(cypher.SyntaxNode) { size++ })
	}
	return max(size, 1)
}

// evalUnits is the work of evaluating expressions of size parts (exprSize) on
// r beyond what the row cost when it was produced: one unit for every eight
// parts, and more for a row of many bindings, which a variable's value is
// searched for in.
func evalUnits(size int, r *Row) int64 {
	return int64(size) * int64(16+r.bindings()) / (16 * 8)
}

// bindings is how many symbols r binds.
func (r *Row) bindings() int {
	return len(r.nodes) + len(r.edges) + len(r.paths) + len(r.scalars)
}

// scanUnits is the work of searching bindings for n symbols one after the
// other: a row keeps them in slices (Row), which is the cheapest thing for the
// handful a pattern has and quadratic for the hundreds a query can write.
func scanUnits(n, bindings int) int64 {
	return int64(n) * int64(bindings) / 64
}

// mergeUnits is the work of merging src's bindings into dst beyond the merged
// row's own: each is searched for among dst's first.
func mergeUnits(dst, src *Row) int64 {
	return scanUnits(src.bindings(), dst.bindings())
}

// aggregateUnits is the work of one aggregate reading its symbol from r.
func aggregateUnits(r *Row) int64 {
	return scanUnits(8, r.bindings())
}

// copyUnits is the work of producing a row of so many bytes beyond the one
// unit every row costs: nothing up to LiveRowBytes.
func copyUnits(bytes int64) int64 {
	return max(0, bytes-LiveRowBytes) / copyBytesPerUnit
}

// heldRows is a set of rows an operator keeps alive while another set is
// built, charged to the live-row budget beside it. hold starts one.
type heldRows struct {
	meter *workMeter
	size  rowSize
}

// hold sets rows aside, so that the row set observed from here on is bounded
// together with them. That set starts empty: whatever was last observed is
// either among rows, or held already, or gone. It fails with ErrBudget once
// everything held exceeds MaxLiveRows.
//
// An operator that turns each row into others holds its input and drops each
// row as it takes it up (drop, with the row's slot in the input cleared), so
// a step that produces a row per row never counts more than one set of them.
func (m *workMeter) hold(rows []*Row) (heldRows, error) {
	h := heldRows{meter: m, size: m.sizeOf(rows)}
	m.held.add(h.size)
	m.live = rowSize{}
	return h, m.checkLive()
}

// take adds the rows last observed to the set held: an operator that collects
// what several runs of another produce holds them while the next run goes on.
func (h *heldRows) take(rows []*Row) error {
	size := h.meter.sizeOf(rows)
	h.size.add(size)
	h.meter.held.add(size)
	h.meter.live = rowSize{}
	h.meter.peakRows = max(h.meter.peakRows, h.size.rows)
	return h.meter.checkLive()
}

// drop gives back one row of the set. Its caller lets go of the row.
func (h *heldRows) drop(r *Row) {
	bytes := rowBytes(r)
	h.size.rows--
	h.size.bytes -= bytes
	h.meter.held.rows--
	h.meter.held.bytes -= bytes
}

// release gives back what is left of the set.
func (h *heldRows) release() {
	h.meter.held.rows -= h.size.rows
	h.meter.held.bytes -= h.size.bytes
	h.size = rowSize{}
}

// finish releases the set and observes it, for an operator that returns the
// rows it held.
func (h *heldRows) finish() error {
	size := h.size
	h.release()
	return h.meter.observeRows(size)
}

// finishWith is finish for a set returned together with rows.
func (h *heldRows) finishWith(rows []*Row) error {
	if err := h.take(rows); err != nil {
		return err
	}
	return h.finish()
}

// grow accounts r, just added to the set of rows size describes, which is the
// one being built: it charges the work of having copied a wide row and fails
// with ErrBudget once the set and everything held beside it exceed
// MaxLiveRows.
func (m *workMeter) grow(size *rowSize, r *Row) error {
	bytes := rowBytes(r)
	size.rows++
	size.bytes += bytes
	if units := copyUnits(bytes); units > 0 {
		if err := m.spend(units); err != nil {
			return err
		}
	}
	return m.observeRows(*size)
}

// holdBytes accounts bytes a query keeps beside its rows (hash keys, id sets,
// projected columns) for as long as it runs, or until releaseBytes.
func (m *workMeter) holdBytes(n int64) error {
	m.held.bytes += n
	return m.checkLive()
}

func (m *workMeter) releaseBytes(n int64) {
	m.held.bytes -= n
}

// editRows runs edit on every row of a set in place and accounts what each
// has grown by. units is the work of editing a row beyond what the row cost
// when it was produced.
func (m *workMeter) editRows(rows []*Row, units func(r *Row) int64, edit func(r *Row) error) error {
	in, err := m.hold(rows)
	if err != nil {
		return err
	}
	var size rowSize
	for _, r := range rows {
		in.drop(r)
		if err := m.pass(units(r)); err != nil {
			return err
		}
		if err := edit(r); err != nil {
			return err
		}
		if err := m.grow(&size, r); err != nil {
			return err
		}
	}
	return m.observeRows(size)
}
