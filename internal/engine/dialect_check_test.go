// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/specterops/dawgs/drivers/pg"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/interpret"
)

// TestJudgeDialectTellsAFailedProbeFromAMismatch pins the split confirmDialect
// acts on: a probe that ran and saw the other rule set's behaviour, or
// neither's, is a mismatch, which rejects at once; a probe that could not run
// is a failure, which only a run of the check with no mismatch retries.
func TestJudgeDialectTellsAFailedProbeFromAMismatch(t *testing.T) {
	observations := []dialectObservation{
		{probe: "agrees", observed: "x", verdict: dialect.Legacy},
		{probe: "other rules", observed: "y", verdict: dialect.V1},
		{probe: "neither", observed: "z", verdict: dialect.Unknown},
		{probe: "could not run", observed: "an error (boom)", failed: true},
	}
	mismatches, failures := judgeDialect(observations, dialect.Legacy)
	if len(mismatches) != 2 || len(failures) != 1 {
		t.Fatalf("mismatches %q, failures %q; want the two probes that ran and disagreed, and the one that failed", mismatches, failures)
	}

	mismatches, failures = judgeDialect(observations[:1], dialect.Legacy)
	if len(mismatches) != 0 || len(failures) != 0 {
		t.Fatalf("an agreeing probe: mismatches %q, failures %q; want none", mismatches, failures)
	}
}

// TestProbeErrorsThatCannotClearAreMismatches pins which probe errors are
// retried. A connection that fails or times out can clear on a later run, and
// so can an error PostgreSQL answers with from SQLSTATE class 08, 53, 57 or
// 58, or a serialization failure or deadlock; any other error PostgreSQL
// answers with, a result of the wrong shape, a translation that fails or a
// closed pool never will, so retrying them only delays the rejection they
// are owed.
func TestProbeErrorsThatCannotClearAreMismatches(t *testing.T) {
	cases := []struct {
		name      string
		err       error
		transient bool
	}{
		{"PostgreSQL is starting up (57P03)", fmt.Errorf("read: %w", &pgconn.PgError{Code: "57P03", Message: "the database system is starting up"}), true},
		{"a connection failure (08006)", &pgconn.PgError{Code: "08006", Message: "connection failure"}, true},
		{"too many connections (53300)", &pgconn.PgError{Code: "53300", Message: "sorry, too many clients already"}, true},
		{"an administrator shut the server down (57P01)", &pgconn.PgError{Code: "57P01", Message: "terminating connection due to administrator command"}, true},
		{"the statement was cancelled (57014)", &pgconn.PgError{Code: "57014", Message: "canceling statement due to user request"}, true},
		{"a system error (58030)", &pgconn.PgError{Code: "58030", Message: "could not read file"}, true},
		{"a serialization failure (40001)", &pgconn.PgError{Code: "40001", Message: "could not serialize access"}, true},
		{"a deadlock (40P01)", &pgconn.PgError{Code: "40P01", Message: "deadlock detected"}, true},
		{"an undefined function (42883)", fmt.Errorf("read: %w", &pgconn.PgError{Code: "42883", Message: "function cypher_compare(jsonb, integer) does not exist"}), false},
		{"a character the encoding cannot hold (22P05)", &pgconn.PgError{Code: "22P05", Message: "untranslatable character"}, false},
		{"an undefined table (42P01)", &pgconn.PgError{Code: "42P01", Message: "relation does not exist"}, false},
		{"another transaction rollback (40002)", &pgconn.PgError{Code: "40002", Message: "integrity constraint violation"}, false},
		{"the connection was refused", &pgconn.ConnectError{}, true},
		{"a network error", fmt.Errorf("read: %w", &net.OpError{Op: "read", Err: errors.New("connection reset by peer")}), true},
		{"the connection ended", fmt.Errorf("receive message: %w", io.ErrUnexpectedEOF), true},
		{"the check's deadline passed", fmt.Errorf("acquire: %w", context.DeadlineExceeded), true},
		{"no row", errors.New("no row"), false},
		{"the wrong number of columns", fmt.Errorf("%d columns, want 2", 3), false},
		{"a translation that fails", fmt.Errorf("translate: %w", errors.New("bloodtrail: the dialect self-check maps no kinds")), false},
		{"a closed pool", errors.New("closed pool"), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			o := probeErrorObservation(probeCompare, tc.err)
			if o.failed != tc.transient || o.verdict != dialect.Unknown || !strings.HasPrefix(o.observed, "an error (") {
				t.Fatalf("observation %+v, want failed=%v (retried) with no verdict", o, tc.transient)
			}
			mismatches, failures := judgeDialect([]dialectObservation{o}, dialect.Legacy)
			if (len(failures) == 1) != tc.transient || (len(mismatches) == 1) == tc.transient {
				t.Fatalf("judged as mismatches %q, failures %q", mismatches, failures)
			}
		})
	}
}

// TestCheckCaseMappingGivesUpAtOnceOnAnErrorThatCannotClear pins how the
// case-mapping check reads the same classification: an error a later run can
// get past is returned, with nothing recorded, for confirmDialect to retry;
// any other gives the verdict none at once, logged.
func TestCheckCaseMappingGivesUpAtOnceOnAnErrorThatCannotClear(t *testing.T) {
	cases := []struct {
		name  string
		err   error
		retry bool
	}{
		{"an undefined function (42883)", &pgconn.PgError{Code: "42883"}, false},
		{"a character the encoding cannot hold (22P05)", fmt.Errorf("probe: %w", &pgconn.PgError{Code: "22P05"}), false},
		{"a result of the wrong shape", errors.New("probe: no row"), false},
		{"a connection failure (08006)", &pgconn.PgError{Code: "08006"}, true},
		{"PostgreSQL is starting up (57P03)", &pgconn.PgError{Code: "57P03"}, true},
		{"the check's deadline passed", fmt.Errorf("settings: %w", context.DeadlineExceeded), true},
	}
	original := observeCaseMappingFunc
	t.Cleanup(func() { observeCaseMappingFunc = original })
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			observeCaseMappingFunc = func(context.Context, *pg.Driver) (caseMappingObservation, error) {
				return caseMappingObservation{}, tc.err
			}
			var buf bytes.Buffer
			e := New(nil, nil, Config{Log: slog.New(slog.NewTextHandler(&buf, nil))})
			e.caseMapping.Store(uint32(interpret.CaseMappingASCII)) // a value none would overwrite

			err := e.checkCaseMapping(context.Background())
			gaveUp := strings.Contains(buf.String(), "could not read the database's ctype")
			switch {
			case tc.retry && (err == nil || gaveUp || e.caseMappingVerdict() != interpret.CaseMappingASCII):
				t.Fatalf("returned %v, gave up %v, verdict %s; want the error returned and nothing recorded", err, gaveUp, e.caseMappingVerdict())
			case !tc.retry && (err != nil || !gaveUp || e.caseMappingVerdict() != interpret.CaseMappingNone):
				t.Fatalf("returned %v, gave up %v, verdict %s; want nil, the verdict none, and the give-up logged", err, gaveUp, e.caseMappingVerdict())
			}
		})
	}
}
