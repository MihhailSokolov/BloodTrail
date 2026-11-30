// SPDX-License-Identifier: Apache-2.0

// dialect_check.go is the engine's startup self-check. The dialect table
// (package dialect) picks the rule set from the linked dawgs version's name;
// these probes look at the behaviour itself, through PostgreSQL and dawgs'
// own translator, and report every place it disagrees with the dialect the
// table picked. Every load runs it first, once (confirmDialect), and any
// disagreement turns the engine off for good (rejectDialect). The probes
// tell the two rule sets apart, so a table entry that names the wrong one
// of the two costs speed, never a wrong answer. They do not check every
// rule: that a version behaves as its rule set says in everything else is
// what the suites, run against every listed version, back.

package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/specterops/dawgs/cypher/frontend"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
)

// dialectCheckTimeout bounds the whole self-check, so a PostgreSQL that does
// not answer cannot park the boot load: a probe still waiting when it expires
// fails, which turns the engine off.
const dialectCheckTimeout = 30 * time.Second

// The probes' names, as a mismatch reports them.
const (
	probeJSONInteger = "JSON integer through the pg result path"
	probeJSONText    = "JSON string holding JSON text through the pg result path"
	probeCompare     = "translation of a property ordering comparison"
	probeAllShortest = "translation of an open-ended allShortestPaths"
)

// dialectValuesSQL selects the value probes' two constants. tx.Raw hands
// its rows to the same dawgs result decoding tx.Query does, behind the
// pooled connection's JSON codecs, which is what a served answer is compared
// against. dawgs v1.0 installs codecs that keep a JSON integer an int64 and
// leaves a decoded JSON string alone; dawgs v0.x decodes the integer to a
// float64 and decodes again a string that looks like JSON.
const dialectValuesSQL = `select '5'::jsonb, '"[1]"'::jsonb`

// dialectCompareCypher orders a property against a number. dawgs v1.0 wraps
// the comparison in cypher_compare; dawgs v0.x compares the property cast to
// the literal's type.
const dialectCompareCypher = `MATCH (n) WHERE n.x < 5 RETURN n`

// dialectAllShortestCypher is an allShortestPaths with no maximum depth.
// dawgs v0.x calls unidirectional_asp_harness for it; dawgs v1.0.0 and
// v1.0.2 call unidirectional_asp_harness_v2, the variant v1.0 picks for an
// expansion without a maximum depth (translate/expansion.go), with the
// optimizer on or off.
const dialectAllShortestCypher = `MATCH p = allShortestPaths((a)-[*1..]->(b)) RETURN p`

// dialectProbeGraphID is the graph id the probes translate for. Translation
// only writes it into the SQL.
const dialectProbeGraphID int32 = 1

// dialectObservation is what one probe saw, and the dialect whose rules
// that is: Unknown when it is neither's, or the probe failed.
type dialectObservation struct {
	probe    string
	observed string
	verdict  dialect.Dialect
}

// mismatch describes o for a check that expected want.
func (o dialectObservation) mismatch(want dialect.Dialect) string {
	matches := "matches no vetted dawgs"
	if o.verdict != dialect.Unknown {
		matches = "matches the " + o.verdict.String() + " rules"
	}
	return fmt.Sprintf("%s: observed %s, which %s, not the %s rules", o.probe, o.observed, matches, want)
}

// CheckDialect runs the startup self-check: it reports every probe whose
// observation does not match d's rules. An empty result confirms d.
//
// The value probes read through pgDriver, so it must be the driver the
// engine compares against, on BloodHound's own pool. A probe that cannot run
// (PostgreSQL unreachable, the deadline passed) is a mismatch too: a dialect
// that cannot be confirmed is not served.
func CheckDialect(ctx context.Context, pgDriver *pg.Driver, d dialect.Dialect) (mismatches []string) {
	for _, o := range observeDialect(ctx, pgDriver, d) {
		if o.verdict != d {
			mismatches = append(mismatches, o.mismatch(d))
		}
	}
	return mismatches
}

// The values of Engine.dialectState.
const (
	dialectPending int32 = iota
	dialectConfirmed
	dialectRejected
)

var (
	// errDialectRejected is a load's refusal once the dialect is rejected:
	// by the self-check, or, for an Unknown dialect, by confirmDialect
	// without probing. Its text names both.
	errDialectRejected = errors.New("engine: the dawgs dialect is rejected: an unrecognised dawgs version, or a failed startup self-check")
	// errDialectUnconfirmed is a load's refusal while the self-check has no
	// verdict yet: the default graph has not resolved, or the check was
	// cancelled.
	errDialectUnconfirmed = errors.New("engine: the dawgs dialect is not confirmed yet")
)

// confirmDialect reports whether cfg.Dialect is confirmed, running the
// startup self-check if nothing has decided it yet. The verdict is decided
// once (Engine.dialectState):
//   - an Unknown dialect has nothing to confirm and is rejected without
//     probing or logging: Open has already said so when the engine is on;
//   - while the default graph is unresolved there is no verdict: dawgs v1.0
//     cannot run the value probes before its schema exists, and the default
//     graph resolving is the sign that it does (runBootLoad's doc);
//   - otherwise CheckDialect runs. No mismatch confirms; a mismatch, a probe
//     that could not run included, rejects (rejectDialect) -- unless ctx was
//     cancelled, in which case the check decided nothing and a later load
//     runs it again.
func (e *Engine) confirmDialect(ctx context.Context) bool {
	if state := e.dialectState.Load(); state != dialectPending {
		return state == dialectConfirmed
	}
	e.dialectMu.Lock()
	defer e.dialectMu.Unlock()
	if state := e.dialectState.Load(); state != dialectPending {
		return state == dialectConfirmed
	}

	if e.cfg.Dialect == dialect.Unknown {
		e.rejectDialect(ctx, nil)
		return false
	}
	if !e.defaultGraphResolved() {
		return false
	}
	mismatches := CheckDialect(ctx, e.pgDriver, e.cfg.Dialect)
	switch {
	case len(mismatches) == 0:
		e.checkCaseMapping(ctx)
		e.dialectState.Store(dialectConfirmed)
		return true
	case ctx.Err() != nil:
		return false
	default:
		e.rejectDialect(ctx, mismatches)
		return false
	}
}

// dialectRefusal is the error a load returns when confirmDialect says no.
func (e *Engine) dialectRefusal() error {
	if e.dialectOff() {
		return errDialectRejected
	}
	return errDialectUnconfirmed
}

// dialectOff reports whether the self-check rejected cfg.Dialect
// (Engine.dialectState).
func (e *Engine) dialectOff() bool {
	return e.dialectState.Load() == dialectRejected
}

// rejectDialect turns the engine off for good: it moves dialectState from
// pending to rejected, once, and releases whatever the boot gap buffer
// holds, since no load will ever consume it. The first rejection carrying
// mismatches logs them at Error; confirmDialect's rejection of an Unknown
// dialect carries none and logs nothing.
func (e *Engine) rejectDialect(ctx context.Context, mismatches []string) {
	if !e.dialectState.CompareAndSwap(dialectPending, dialectRejected) {
		return
	}
	e.bootGap.deactivate()
	if len(mismatches) == 0 {
		return
	}
	version, _ := dialect.LinkedDawgsVersion()
	e.cfg.Log.ErrorContext(ctx, "bloodtrail: dawgs behaviour does not match the expected rules, engine disabled",
		slog.String("dawgs", version),
		slog.String("dialect", e.cfg.Dialect.String()),
		slog.String("mismatches", strings.Join(mismatches, "; ")),
	)
}

// observeDialect runs every probe, in a fixed order. d is the dialect being
// checked: the translation probes translate as the pg driver of d
// translates Cypher text (textTranslationOptions), which is what the
// translate gate then reads.
func observeDialect(ctx context.Context, pgDriver *pg.Driver, d dialect.Dialect) []dialectObservation {
	ctx, cancel := context.WithTimeout(ctx, dialectCheckTimeout)
	defer cancel()

	observations := make([]dialectObservation, 0, 4)
	if integer, text, err := probeJSONValues(ctx, pgDriver); err != nil {
		failed := fmt.Sprintf("an error (%v)", err)
		observations = append(observations,
			dialectObservation{probe: probeJSONInteger, observed: failed},
			dialectObservation{probe: probeJSONText, observed: failed},
		)
	} else {
		observations = append(observations, classifyJSONInteger(integer), classifyJSONText(text))
	}
	return append(observations, observeCompare(ctx, d), observeAllShortest(ctx, d))
}

// probeJSONValues reads dialectValuesSQL's row through a read transaction
// on pgDriver.
func probeJSONValues(ctx context.Context, pgDriver *pg.Driver) (integer, text any, err error) {
	err = pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
		result := tx.Raw(dialectValuesSQL, nil)
		defer result.Close()
		if !result.Next() {
			if err := result.Error(); err != nil {
				return err
			}
			return errors.New("no row")
		}
		values := result.Values()
		if len(values) != 2 {
			return fmt.Errorf("%d columns, want 2", len(values))
		}
		integer, text = values[0], values[1]
		return result.Error()
	})
	return integer, text, err
}

// classifyJSONInteger: float64 is dawgs v0.x, int64 is dawgs v1.0.
func classifyJSONInteger(v any) dialectObservation {
	o := dialectObservation{probe: probeJSONInteger, observed: fmt.Sprintf("%T %v", v, v)}
	switch {
	case reflect.DeepEqual(v, float64(5)):
		o.verdict = dialect.Legacy
	case reflect.DeepEqual(v, int64(5)):
		o.verdict = dialect.V1
	}
	return o
}

// classifyJSONText: the string decoded again into []any{float64(1)} is
// dawgs v0.x, the string itself is dawgs v1.0.
func classifyJSONText(v any) dialectObservation {
	o := dialectObservation{probe: probeJSONText, observed: fmt.Sprintf("%T %#v", v, v)}
	switch {
	case reflect.DeepEqual(v, []any{float64(1)}):
		o.verdict = dialect.Legacy
	case reflect.DeepEqual(v, "[1]"):
		o.verdict = dialect.V1
	}
	return o
}

// observeCompare: a cypher_compare call is dawgs v1.0, none is dawgs v0.x.
func observeCompare(ctx context.Context, d dialect.Dialect) dialectObservation {
	o := dialectObservation{probe: probeCompare}
	names, err := translatedFunctionNames(ctx, dialectCompareCypher, d)
	switch {
	case err != nil:
		o.observed = fmt.Sprintf("an error (%v)", err)
	case slices.Contains(names, "cypher_compare"):
		o.observed, o.verdict = "a cypher_compare call", dialect.V1
	default:
		o.observed, o.verdict = "no cypher_compare call", dialect.Legacy
	}
	return o
}

// observeAllShortest reads which shortest-path function the translation
// calls. One dawgs v0.x harness alone (unidirectional_asp_harness, or
// bidirectional_asp_harness, which v0.x uses for bound endpoints) is dawgs
// v0.x. One function only dawgs v1.0 has alone is dawgs v1.0:
// unidirectional_asp_harness_v2, which v1.0.0 and v1.0.2 call here, or one
// of the predecessor-DAG functions v1.0 uses for bound endpoints. The names
// are strings, not pgsql identifiers, because those exist only in dawgs v1.0.
func observeAllShortest(ctx context.Context, d dialect.Dialect) dialectObservation {
	o := dialectObservation{probe: probeAllShortest}
	names, err := translatedFunctionNames(ctx, dialectAllShortestCypher, d)
	if err != nil {
		o.observed = fmt.Sprintf("an error (%v)", err)
		return o
	}

	var called []string
	for _, name := range names {
		if strings.Contains(name, "_harness") || strings.HasPrefix(name, "all_shortest_paths") {
			called = append(called, name)
		}
	}
	slices.Sort(called)
	called = slices.Compact(called)
	o.observed = fmt.Sprintf("calls %v", called)
	if len(called) == 1 {
		switch called[0] {
		case "unidirectional_asp_harness", "bidirectional_asp_harness":
			o.verdict = dialect.Legacy
		case "unidirectional_asp_harness_v2", "all_shortest_paths_dag", "all_shortest_paths_dag_v2":
			o.verdict = dialect.V1
		}
	}
	return o
}

// translatedFunctionNames parses text, translates it as the pg driver of d
// would, and returns the name of every SQL function the translation calls.
func translatedFunctionNames(ctx context.Context, text string, d dialect.Dialect) ([]string, error) {
	q, err := frontend.ParseCypher(frontend.NewContext(), text)
	if err != nil {
		return nil, fmt.Errorf("parse: %w", err)
	}
	result, err := translateAsPG(ctx, q, noKindMapper{}, dialectProbeGraphID, d)
	if err != nil {
		return nil, fmt.Errorf("translate: %w", err)
	}
	calls := functionCalls(result.Statement)
	names := make([]string, 0, len(calls))
	for _, call := range calls {
		names = append(names, string(call.Function))
	}
	return names, nil
}

// noKindMapper is the KindMapper for the probes' translations, which name no
// kind. It refuses every lookup, so a translation that needed one fails, and
// with it the probe, rather than running on invented ids.
type noKindMapper struct{}

func (noKindMapper) MapKinds(context.Context, graph.Kinds) ([]int16, error) {
	return nil, errors.New("bloodtrail: the dialect self-check maps no kinds")
}

func (noKindMapper) AssertKinds(context.Context, graph.Kinds) ([]int16, error) {
	return nil, errors.New("bloodtrail: the dialect self-check asserts no kinds")
}
