// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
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
// retried. PostgreSQL answering with an error, and a connection that fails or
// times out, can clear on a later run; a result of the wrong shape, a
// translation that fails or a closed pool never will, so retrying them only
// delays the rejection they are owed.
func TestProbeErrorsThatCannotClearAreMismatches(t *testing.T) {
	cases := []struct {
		name      string
		err       error
		transient bool
	}{
		{"PostgreSQL answered with an error", fmt.Errorf("read: %w", &pgconn.PgError{Code: "57P03", Message: "the database system is starting up"}), true},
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
