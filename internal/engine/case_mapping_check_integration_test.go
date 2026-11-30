// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/specterops/dawgs/drivers/pg"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/interpret"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// caseMappingGiveUpMessage is the Warn checkCaseMapping's verdict of none
// logs when the check cannot be completed.
const caseMappingGiveUpMessage = "bloodtrail: could not read the database's ctype, case mapping goes to PostgreSQL"

// countingCaseMappingObserver replaces observeCaseMappingFunc for the test:
// each call is counted, the first failures calls return fail(), and the rest
// read the database as production does.
func countingCaseMappingObserver(t *testing.T, failures int, fail func() error) *atomic.Int32 {
	t.Helper()
	var calls atomic.Int32
	original := observeCaseMappingFunc
	t.Cleanup(func() { observeCaseMappingFunc = original })
	observeCaseMappingFunc = func(ctx context.Context, pgDriver *pg.Driver) (caseMappingObservation, error) {
		if int(calls.Add(1)) <= failures {
			return caseMappingObservation{}, fail()
		}
		return original(ctx, pgDriver)
	}
	return &calls
}

// transientCaseMappingError is a PostgreSQL error a later run gets past: the
// server is starting up.
func transientCaseMappingError() error {
	return &pgconn.PgError{Code: "57P03", Message: "the database system is starting up (injected by the test)"}
}

// linkedCaseMappingVerdict is the verdict the test database gets.
func linkedCaseMappingVerdict(t *testing.T, pgDriver *pg.Driver) interpret.CaseMapping {
	t.Helper()
	o, err := observeCaseMapping(context.Background(), pgDriver)
	if err != nil {
		t.Fatalf("observe the test database's case mapping: %v", err)
	}
	return o.verdict()
}

// TestConfirmDialectChecksCaseMappingOnlyOnceConfirmed pins where the
// case-mapping check runs: once the dialect's own probes have confirmed it,
// and before confirmDialect reports it confirmed, so that no snapshot is
// published, and no query served, before its verdict is in. A dialect the
// probes reject, or a run whose probes could not reach PostgreSQL, never
// reaches it.
func TestConfirmDialectChecksCaseMappingOnlyOnceConfirmed(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	want := linkedCaseMappingVerdict(t, pgDriver)
	if want == interpret.CaseMappingNone {
		t.Fatal("the test database's verdict is none, so a stored verdict cannot be told from none")
	}

	t.Run("probes reject", func(t *testing.T) {
		calls := countingCaseMappingObserver(t, 0, nil)
		eng, buf := newDialectCheckEngine(pgDriver, pool, otherDialect(t, graphtest.TestDialect()), "")
		defer stopEngineAndCloseWritePool(eng)
		if eng.confirmDialect(ctx) || !eng.dialectOff() {
			t.Fatalf("the other dialect was not rejected:\n%s", buf.String())
		}
		if n := calls.Load(); n != 0 {
			t.Fatalf("the case-mapping check ran %d time(s) for a rejected dialect", n)
		}
	})

	t.Run("probes could not run", func(t *testing.T) {
		calls := countingCaseMappingObserver(t, 0, nil)
		var refusing atomic.Bool
		refusedDriver, refusedPool := refusingDialectPool(t, ctx, dsn, &refusing)
		eng, buf := newDialectCheckEngine(refusedDriver, refusedPool, graphtest.TestDialect(), "")
		defer stopEngineAndCloseWritePool(eng)
		if eng.confirmDialect(ctx) || eng.dialectState.Load() != dialectPending {
			t.Fatalf("a run whose probes could not reach PostgreSQL decided the dialect (state %d):\n%s", eng.dialectState.Load(), buf.String())
		}
		if n := calls.Load(); n != 0 {
			t.Fatalf("the case-mapping check ran %d time(s) on a run whose probes could not run", n)
		}
	})

	t.Run("probes confirm", func(t *testing.T) {
		calls := countingCaseMappingObserver(t, 0, nil)
		eng, buf := newDialectCheckEngine(pgDriver, pool, graphtest.TestDialect(), "")
		defer stopEngineAndCloseWritePool(eng)
		if !eng.confirmDialect(ctx) {
			t.Fatalf("the linked dialect was not confirmed:\n%s", buf.String())
		}
		if n := calls.Load(); n != 1 {
			t.Fatalf("the case-mapping check ran %d time(s), want 1", n)
		}
		if got := eng.caseMappingVerdict(); got != want {
			t.Fatalf("verdict %s once confirmed, want %s", got, want)
		}
		if !eng.confirmDialect(ctx) || calls.Load() != 1 {
			t.Fatalf("a second confirmDialect ran the check again (%d calls)", calls.Load())
		}
	})
}

// TestConfirmDialectRetriesACaseMappingCheckThatCouldNotRun: a case-mapping
// check that PostgreSQL could not answer for a moment says nothing about the
// database's ctype. The run decides nothing, is counted and logged as one
// that could not finish, and the next run settles both the dialect and the
// verdict, so a transient error does not leave case mapping with PostgreSQL
// for the life of the process.
func TestConfirmDialectRetriesACaseMappingCheckThatCouldNotRun(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	want := linkedCaseMappingVerdict(t, pgDriver)

	calls := countingCaseMappingObserver(t, 1, transientCaseMappingError)
	eng, buf := newDialectCheckEngine(pgDriver, pool, graphtest.TestDialect(), "")
	defer stopEngineAndCloseWritePool(eng)

	if eng.confirmDialect(ctx) {
		t.Fatalf("confirmed although the case-mapping check could not run:\n%s", buf.String())
	}
	if state := eng.dialectState.Load(); state != dialectPending || eng.dialectCheckFailures != 1 {
		t.Fatalf("state %d with %d failure(s) counted, want pending with 1", state, eng.dialectCheckFailures)
	}
	if logged := buf.String(); !strings.Contains(logged, dialectRetryMessage) || !strings.Contains(logged, "case mapping") || strings.Contains(logged, caseMappingGiveUpMessage) {
		t.Fatalf("want one retry naming the case-mapping check, and no verdict of none:\n%s", logged)
	}
	if got := eng.caseMappingVerdict(); got != interpret.CaseMappingNone {
		t.Fatalf("verdict %s before the check has completed, want none", got)
	}

	if !eng.confirmDialect(ctx) || eng.dialectState.Load() != dialectConfirmed {
		t.Fatalf("the next run did not confirm (state %d):\n%s", eng.dialectState.Load(), buf.String())
	}
	if got := eng.caseMappingVerdict(); got != want || calls.Load() != 2 {
		t.Fatalf("verdict %s after %d check(s), want %s after 2", got, calls.Load(), want)
	}
}

// TestConfirmDialectKeepsTheEngineWhenOnlyTheCaseMappingCheckKeepsFailing:
// when the case-mapping check still cannot run on the self-check's last
// attempt, but the dialect's own probes confirmed it on that run, the
// dialect is confirmed with a verdict of none -- case mapping goes to
// PostgreSQL -- rather than rejected: the ctype decides only case mapping,
// not whether the engine runs.
func TestConfirmDialectKeepsTheEngineWhenOnlyTheCaseMappingCheckKeepsFailing(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)

	const attempts = 2
	calls := countingCaseMappingObserver(t, attempts, transientCaseMappingError)
	eng, buf := newDialectCheckEngine(pgDriver, pool, graphtest.TestDialect(), "")
	eng.dialectCheckAttemptsOverride = attempts
	defer stopEngineAndCloseWritePool(eng)

	if eng.confirmDialect(ctx) {
		t.Fatalf("the first run confirmed although the case-mapping check could not run:\n%s", buf.String())
	}
	if !eng.confirmDialect(ctx) || eng.dialectState.Load() != dialectConfirmed {
		t.Fatalf("the last attempt did not confirm the dialect (state %d):\n%s", eng.dialectState.Load(), buf.String())
	}
	logged := buf.String()
	if got := eng.caseMappingVerdict(); got != interpret.CaseMappingNone || calls.Load() != attempts {
		t.Fatalf("verdict %s after %d check(s), want none after %d", got, calls.Load(), attempts)
	}
	if strings.Contains(logged, dialectMismatchMessage) || strings.Count(logged, caseMappingGiveUpMessage) != 1 {
		t.Fatalf("want no rejection and one verdict of none logged:\n%s", logged)
	}
}

// TestConfirmDialectSettlesACaseMappingCheckThatCannotSucceed: an error no
// later run gets past -- a probe result of the wrong shape -- gives the
// verdict none at once, logged, and confirms the dialect without a retry.
func TestConfirmDialectSettlesACaseMappingCheckThatCannotSucceed(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)

	calls := countingCaseMappingObserver(t, 1, func() error { return errors.New("probe: no row (injected by the test)") })
	eng, buf := newDialectCheckEngine(pgDriver, pool, graphtest.TestDialect(), "")
	defer stopEngineAndCloseWritePool(eng)

	if !eng.confirmDialect(ctx) || eng.dialectState.Load() != dialectConfirmed {
		t.Fatalf("a case-mapping check that cannot succeed held up the dialect (state %d):\n%s", eng.dialectState.Load(), buf.String())
	}
	logged := buf.String()
	if got := eng.caseMappingVerdict(); got != interpret.CaseMappingNone || calls.Load() != 1 {
		t.Fatalf("verdict %s after %d check(s), want none after 1", got, calls.Load())
	}
	if strings.Contains(logged, dialectRetryMessage) || !strings.Contains(logged, caseMappingGiveUpMessage) {
		t.Fatalf("want the verdict of none logged and no retry:\n%s", logged)
	}
}
