// SPDX-License-Identifier: Apache-2.0

// dialect_check.go is the engine's startup self-check. The dialect table
// (package dialect) picks the rule set from the linked dawgs version's name;
// these probes look at the behaviour itself, through PostgreSQL and dawgs'
// own translator, and report every place it disagrees with the dialect the
// table picked. Every load runs it first, until it has a verdict
// (confirmDialect), and any disagreement turns the engine off for good
// (rejectDialect); a probe that cannot run is retried a bounded number of
// times before it counts as one (dialectCheckAttempts). The probes
// tell the two rule sets apart, so a table entry that names the wrong one
// of the two costs speed, never a wrong answer. They do not check every
// rule: that a version behaves as its rule set says in everything else is
// what the suites, run against every listed version, back.

package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/specterops/dawgs/cypher/frontend"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
)

// dialectCheckTimeout bounds one run of the self-check's probes, so a
// PostgreSQL that does not answer cannot park the boot load: a probe still
// waiting when it expires fails, which leaves the check without a verdict
// (confirmDialect). The run whose probes confirm the dialect also runs the
// case-mapping check under dialectMu, bounded by caseMappingCheckTimeout, so a
// concurrent caller waits on dialectMu for up to dialectCheckTimeout +
// caseMappingCheckTimeout, 60 s.
const dialectCheckTimeout = 30 * time.Second

// dialectCheckAttempts is how many runs of the self-check may end without a
// verdict, because a probe hit an error a later run can get past
// (transientProbeError), before the dialect is rejected anyway. Such an error
// says nothing about the dialect -- a reset connection, a pool BloodHound
// saturated during startup, a PostgreSQL restarting or out of connections --
// so rejecting on the first such run turned the engine off until the next
// restart for a moment's outage. The boot load retries on the same doubling
// backoff its loads use (fallbackRetryInterval up to fallbackRetryMax), so
// ten runs wait about 50 s between them in all, plus
// each run's own time: long enough for a connection to come back or a
// restarting PostgreSQL to accept one, and a bound on how long an engine
// that can never run a probe stays undecided.
const dialectCheckAttempts = 10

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

	// failed records that the probe could not run for a reason a later run
	// can get past (transientProbeError), so it observed nothing: observed
	// then describes the error. A probe error that cannot clear is not
	// failed: it has no verdict, so it is a mismatch.
	failed bool
}

// probeErrorObservation is what probe observed when err stopped it: no
// verdict, and failed -- retried rather than rejected -- only when err can
// clear (transientProbeError).
func probeErrorObservation(probe string, err error) dialectObservation {
	return dialectObservation{probe: probe, observed: fmt.Sprintf("an error (%v)", err), failed: transientProbeError(err)}
}

// transientProbeError reports whether err is one a later run of a probe can
// get past: a deadline (the check's own, which a saturated pool runs into)
// or a cancellation; PostgreSQL answering with an error that can clear
// (transientSQLState: a server starting up, out of connections, shutting
// down); or a connection refused, reset or cut off. Every other error a probe
// can return is deterministic: any other error PostgreSQL answers with (an
// undefined function, a character the database's encoding cannot hold), a
// value probe's result of the wrong shape ("no row", the wrong number of
// columns), a translation that fails to parse or translate, a pool that has
// been closed. No later run gets past those, so they are mismatches, and
// reject at once.
func transientProbeError(err error) bool {
	var (
		pgErr      *pgconn.PgError
		connectErr *pgconn.ConnectError
		netErr     net.Error
	)
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return true
	case errors.As(err, &pgErr):
		return transientSQLState(pgErr.Code)
	case errors.As(err, &connectErr), errors.As(err, &netErr):
		return true
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, pgconn.ErrConnClosed):
		return true
	}
	return pgconn.SafeToRetry(err) || pgconn.Timeout(err)
}

// transientSQLState reports whether a PostgreSQL error with SQLSTATE code can
// clear on a later run: class 08 (connection exception), 53 (insufficient
// resources: too many connections, out of memory or disk), 57 (operator
// intervention: an administrator's shutdown, a cancelled statement, a server
// starting up) and 58 (system error), and the two rollbacks a retry is meant
// for, serialization failure (40001) and deadlock (40P01).
func transientSQLState(code string) bool {
	if code == "40001" || code == "40P01" {
		return true
	}
	if len(code) != 5 {
		return false
	}
	switch code[:2] {
	case "08", "53", "57", "58":
		return true
	}
	return false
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
// (PostgreSQL unreachable, the deadline passed) is reported too: a dialect
// that cannot be confirmed is not served. The engine itself tells the two
// apart (judgeDialect): it retries a run whose only reports are probes that
// could not run (confirmDialect).
func CheckDialect(ctx context.Context, pgDriver *pg.Driver, d dialect.Dialect) (mismatches []string) {
	for _, o := range observeDialect(ctx, pgDriver, d) {
		if o.verdict != d {
			mismatches = append(mismatches, o.mismatch(d))
		}
	}
	return mismatches
}

// judgeDialect splits observations against d into genuine mismatches --
// probes that ran and saw something other than d's rules -- and failures,
// probes that could not run. Both are described as CheckDialect describes
// them.
func judgeDialect(observations []dialectObservation, d dialect.Dialect) (mismatches, failures []string) {
	for _, o := range observations {
		switch {
		case o.failed:
			failures = append(failures, o.mismatch(d))
		case o.verdict != d:
			mismatches = append(mismatches, o.mismatch(d))
		}
	}
	return mismatches, failures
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
	// verdict yet: the default graph has not resolved, the check was
	// cancelled, or a probe could not run.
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
//   - otherwise the probes run (observeDialect). No mismatch confirms, and a
//     probe that ran and saw another rule set's behaviour, or neither's,
//     rejects (rejectDialect) -- unless ctx was cancelled, in which case the
//     check decided nothing and a later load runs it again;
//   - a probe that could not run for a reason that can clear
//     (transientProbeError), with no mismatch beside it, is no verdict
//     either: it says nothing about the dialect. It is logged at Warn and
//     counted, and the caller retries -- the boot load on its backoff
//     (runBootLoad), the fallback recovery on its own -- until a verdict or
//     dialectCheckAttempts such runs, and the last of those rejects. A probe
//     error that cannot clear is a mismatch, and rejects at once;
//   - the run whose probes confirm the dialect then runs the case-mapping
//     check (checkCaseMapping), before it stores the verdict, so nothing is
//     served before the case-mapping verdict is in. A check that could not
//     run for a reason that can clear makes the run one more that could not
//     finish, retried the same way, except that the last attempt confirms
//     the dialect with case mapping left to PostgreSQL (giveUpCaseMapping)
//     rather than rejecting it: the ctype decides only case mapping.
//
// Each call holds dialectMu for one run of the probes and the case-mapping
// check at most, which dialectCheckTimeout + caseMappingCheckTimeout bound at
// 60 s; the retries wait outside it.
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
	mismatches, failures := judgeDialect(observeDialect(ctx, e.pgDriver, e.cfg.Dialect), e.cfg.Dialect)
	var caseMappingErr error
	if len(mismatches) == 0 && len(failures) == 0 {
		// The probes confirm the dialect. The case-mapping check runs only
		// now, and before the Store, so that nothing is served before its
		// verdict is in; one that could not run is retried like a probe.
		if caseMappingErr = e.checkCaseMapping(ctx); caseMappingErr == nil {
			e.dialectState.Store(dialectConfirmed)
			return true
		}
		failures = []string{fmt.Sprintf("case mapping check: an error (%v)", caseMappingErr)}
	}
	switch {
	case ctx.Err() != nil:
		return false
	case len(mismatches) > 0:
		e.rejectDialect(ctx, append(mismatches, failures...))
		return false
	}

	e.dialectCheckFailures++
	attempts := e.dialectCheckAttemptLimit()
	if e.dialectCheckFailures >= attempts {
		if caseMappingErr != nil {
			// This run's probes confirmed the dialect; only the database's
			// ctype could not be read, which costs case mapping, not the
			// engine.
			e.giveUpCaseMapping(ctx, caseMappingErr)
			e.dialectState.Store(dialectConfirmed)
			return true
		}
		e.rejectDialect(ctx, failures)
		return false
	}
	e.cfg.Log.WarnContext(ctx, "bloodtrail: dawgs self-check could not run, will retry",
		slog.Int("attempt", e.dialectCheckFailures),
		slog.Int("attempts", attempts),
		slog.String("errors", strings.Join(failures, "; ")),
	)
	return false
}

// dialectCheckAttemptLimit is dialectCheckAttempts, or the engine's test
// override.
func (e *Engine) dialectCheckAttemptLimit() int {
	if e.dialectCheckAttemptsOverride > 0 {
		return e.dialectCheckAttemptsOverride
	}
	return dialectCheckAttempts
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
		observations = append(observations, probeErrorObservation(probeJSONInteger, err), probeErrorObservation(probeJSONText, err))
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
		o = probeErrorObservation(probeCompare, err)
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
		return probeErrorObservation(probeAllShortest, err)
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
