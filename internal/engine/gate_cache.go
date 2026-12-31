// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"container/list"
	"context"
	"reflect"
	"sync"

	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/cypher/models/pgsql/translate"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/interpret"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// gate_cache.go keeps what TryCypher reads off a query's translation, so a
// query text served again is not translated again. dawgs' translator costs
// tens to hundreds of microseconds a query, more under dawgs v1.0 than v0.x,
// and BloodHound sends the same pre-built texts over and over.
//
// A cached verdict is reused only where translating again would give the
// same verdict. translateAsPG is a function of exactly these inputs:
//
//   - the parsed query, which is the query text parsed by the dawgs the
//     binary links (frontend.ParseCypher holds no state across calls);
//   - the graph id (the snapshot's Base().GraphID);
//   - the translation options (textTranslationOptions): constant under
//     dialect.V1, and under dialect.Legacy set by the driver's optimizer
//     setting (pg.OptimizedTranslationEnabled), which is read once per call
//     and gives both the key and the translation;
//   - the kind mapper's answers: the translator reaches the snapshot only
//     through snapshotKindMapper.MapKinds, name by name.
//
// The translators of every dawgs release in the dialect table read nothing
// else: their translate, optimize, pgsql and format
// packages hold no mutable package state (no sync or atomic state, no
// setters, package variables only constant tables), and use the context only
// to hand it to the kind mapper, never ctx.Value or ctx.Err. So the cache
// key is the text, the dialect, the graph id and the options' optimizer mode,
// and an entry also records every kind name the translator asked for with its
// answer; on a hit each name is resolved again against the View the query
// runs on, and any different answer -- a kind added, renamed or given another
// id -- translates afresh. What TryCypher asks of the translation (the
// all-shortest-paths semantics, the ranges unrolled, the column count, the
// ORDER BY checks) is fixed by the text too, but is stored and compared all
// the same. The unregistered edge kinds the mapper lets the translation see
// are fixed by the text and the View's kinds, and are compared with the rest.

// maxGateCacheEntries bounds the number of cached verdicts, and
// maxGateCacheTextBytes the text a cached one may have, so the cache holds at
// most a few megabytes whatever queries arrive. A longer text is translated
// every time, as before.
const (
	maxGateCacheEntries   = 512
	maxGateCacheTextBytes = 8 << 10
)

// gateQuestion is what TryCypher needs from a query's translation: the
// all-shortest-paths semantics when the plan has an allShortestPaths step,
// whether PostgreSQL answers it as the query is written, under dialect.Legacy
// with the unrolledRanges ranges the plan counted written as fixed steps
// (interpret.Query.UnrolledRanges), and under dialect.V1 the column names for
// a RETURN of columns items and whether the ORDER BY, of sortItems items,
// sorts as orderChecks require. The translation may find the kind names in
// unregisteredEdgeKinds missing (interpret.Query.UnregisteredEdgeKinds), and
// no others.
type gateQuestion struct {
	allShortest    bool
	unrolledRanges int
	columns        int
	sortItems      int
	orderChecks    []interpret.OrderAliasCheck

	unregisteredEdgeKinds []string
}

// gateVerdict is the translation's answer to a gateQuestion. translated is
// false when dawgs' translator rejects the query; the other fields are then
// unset.
type gateVerdict struct {
	translated  bool
	asWritten   bool // translatesAsWritten, and the ranges unrolled
	semantics   allShortestSemantics
	columnNames []string
	namesOK     bool
	orderOK     bool
}

// gateKey identifies the inputs of a translation other than the kind
// mapper's answers (see this file's doc). optimizerMode is the only part of
// textTranslationOptions that varies within a dialect.
type gateKey struct {
	text          string
	dialect       dialect.Dialect
	graphID       int32
	optimizerMode translate.OptimizerMode
}

// gateKindLookup is one kind name the translator asked the kind mapper
// for, and the View's answer.
type gateKindLookup struct {
	name  string
	id    snapshot.KindID
	found bool
}

// gateEntry is one cached verdict.
type gateEntry struct {
	key      gateKey
	question gateQuestion
	verdict  gateVerdict
	lookups  []gateKindLookup
}

// gateCache is a bounded, least-recently-used cache of gate verdicts. Its
// zero value is ready to use, and it is safe for concurrent use.
type gateCache struct {
	mu      sync.Mutex
	entries map[gateKey]*list.Element
	recency list.List // of *gateEntry, most recently used first
}

// recordingKindMapper is snapshotKindMapper noting every name it is asked
// for, with the answer, for a gateEntry.
type recordingKindMapper struct {
	snapshotKindMapper
	lookups []gateKindLookup
}

func (m *recordingKindMapper) MapKinds(ctx context.Context, kinds graph.Kinds) ([]int16, error) {
	for _, kind := range kinds {
		id, found := m.kinds.ID(kind.String())
		m.lookups = append(m.lookups, gateKindLookup{name: kind.String(), id: id, found: found})
	}
	return m.snapshotKindMapper.MapKinds(ctx, kinds)
}

// gateVerdictFor answers question for the query rq parsed from text, on
// snap under dialect d, from the cache when an entry for the same inputs
// still holds, else by translating a copy of rq (dawgs' optimizer can
// modify the tree it is given) and caching the result.
func (c *gateCache) gateVerdictFor(ctx context.Context, text string, rq *cypher.RegularQuery, snap *snapshot.View, d dialect.Dialect, question gateQuestion) gateVerdict {
	// One read of the options gives both the key and the translation.
	options := textTranslationOptions(d)
	key := gateKey{text: text, dialect: d, graphID: int32(snap.Base().GraphID), optimizerMode: options.OptimizerMode}
	cacheable := len(text) <= maxGateCacheTextBytes
	if cacheable {
		if verdict, hit := c.lookup(key, question, snap.Kinds()); hit {
			return verdict
		}
	}

	verdict, lookups := translateForVerdict(ctx, cypher.Copy(rq), snap, d, options, question)
	if cacheable {
		kept := verdict
		kept.columnNames = append([]string(nil), verdict.columnNames...)
		question.orderChecks = append([]interpret.OrderAliasCheck(nil), question.orderChecks...)
		question.unregisteredEdgeKinds = append([]string(nil), question.unregisteredEdgeKinds...)
		c.store(&gateEntry{key: key, question: question, verdict: kept, lookups: lookups})
	}
	return verdict
}

// lookup returns the verdict cached for key, if its question is question
// and every kind it was translated with resolves the same way in kinds. An
// entry that no longer holds is dropped.
func (c *gateCache) lookup(key gateKey, question gateQuestion, kinds *snapshot.KindTable) (gateVerdict, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	element, found := c.entries[key]
	if !found {
		return gateVerdict{}, false
	}
	entry := element.Value.(*gateEntry)
	if !reflect.DeepEqual(entry.question, question) || !lookupsHold(entry.lookups, kinds) {
		c.recency.Remove(element)
		delete(c.entries, key)
		return gateVerdict{}, false
	}
	c.recency.MoveToFront(element)
	verdict := entry.verdict
	// The names become a result's Keys, which a caller may change.
	verdict.columnNames = append([]string(nil), verdict.columnNames...)
	return verdict, true
}

// store caches entry, replacing any entry for its key and evicting the
// least recently used one past maxGateCacheEntries.
func (c *gateCache) store(entry *gateEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = map[gateKey]*list.Element{}
	}
	if element, found := c.entries[entry.key]; found {
		c.recency.Remove(element)
	}
	c.entries[entry.key] = c.recency.PushFront(entry)
	for c.recency.Len() > maxGateCacheEntries {
		oldest := c.recency.Back()
		c.recency.Remove(oldest)
		delete(c.entries, oldest.Value.(*gateEntry).key)
	}
}

// len reports the number of cached verdicts.
func (c *gateCache) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.recency.Len()
}

// lookupsHold reports whether every recorded kind name resolves in kinds
// exactly as it did when the entry was translated.
func lookupsHold(lookups []gateKindLookup, kinds *snapshot.KindTable) bool {
	for _, l := range lookups {
		id, found := kinds.ID(l.name)
		if found != l.found || (found && id != l.id) {
			return false
		}
	}
	return true
}

// translateForVerdict translates rq through dawgs' own translator with
// options, as translateGate does with textTranslationOptions, recording the
// kind names it asks for, and answers question from the translation.
func translateForVerdict(ctx context.Context, rq *cypher.RegularQuery, snap *snapshot.View, d dialect.Dialect, options translate.Options, question gateQuestion) (verdict gateVerdict, lookups []gateKindLookup) {
	mapper := &recordingKindMapper{snapshotKindMapper: snapshotKindMapper{kinds: snap.Kinds(), unregisteredEdgeKinds: question.unregisteredEdgeKinds}}
	defer func() {
		// translateAsPG recovers a panic in the translator; this covers the
		// verdict's own reading of the statement.
		if recover() != nil {
			verdict = gateVerdict{}
		}
		lookups = mapper.lookups
	}()

	translation, err := translateWithOptions(ctx, rq, mapper, int32(snap.Base().GraphID), options)
	if err != nil {
		return gateVerdict{}, nil
	}
	verdict.translated = true
	verdict.asWritten = translatesAsWritten(translation.Statement, int32(snap.Base().GraphID), d) &&
		(d != dialect.Legacy || unrolledRanges(translation) == question.unrolledRanges)
	if question.allShortest {
		verdict.semantics = harnessSemantics(translation.Statement, d)
	}
	if d == dialect.V1 {
		verdict.columnNames, verdict.namesOK = translatedColumnNames(translation.Statement, question.columns)
		verdict.orderOK = len(question.orderChecks) == 0 || translatedOrderFollowsAliases(translation.Statement, question.sortItems, question.orderChecks)
	}
	return verdict, nil
}

// unrolledRanges counts the variable-length steps dawgs' optimizer turned
// into fixed steps in translation (the ExactRangeExpansion lowering); none
// with the optimizer off.
func unrolledRanges(translation translate.Result) int {
	if plan := translation.Optimization.LoweringPlan; plan != nil {
		return len(plan.ExactRangeExpansion)
	}
	return 0
}
