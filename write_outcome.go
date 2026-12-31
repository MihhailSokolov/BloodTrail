// SPDX-License-Identifier: Apache-2.0

package bloodtrail

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/MihhailSokolov/BloodTrail/internal/engine"
)

// noteWriteOutcome marks scope's outcome as unknown when err, which a write
// call just returned, does not prove that PostgreSQL has finished with what
// the call sent (writeOutcomeProven), and returns err unchanged. The engine
// then waits for PostgreSQL before it reads the write back (the write fence,
// internal/engine/write_fence.go).
func noteWriteOutcome(scope *engine.WriteScope, err error) error {
	if !writeOutcomeProven(err) {
		scope.NoteOutcomeUnknown()
	}
	return err
}

// writeOutcomeProven reports whether err, returned by a write call, proves
// that PostgreSQL runs nothing of that call any more: it answered, or nothing
// it could still act on was sent.
//
// Any other error is the client's own account of a connection it gave up:
// pgx answers a cancelled context or a broken connection by abandoning it at
// once, while the server may still be running the statement and commit it
// afterwards. An error this does not recognize counts as one of those. That
// costs a failed write a short wait, where the opposite guess would leave the
// replica without a row PostgreSQL holds.
func writeOutcomeProven(err error) bool {
	switch {
	case err == nil:
		return true
	case errors.Is(err, pgx.ErrTxClosed), errors.Is(err, pgx.ErrTxCommitRollback):
		// The first sends nothing. The second is PostgreSQL answering a
		// COMMIT with ROLLBACK.
		return true
	case pgconn.SafeToRetry(err) && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)):
		// The context was already done when pgx was about to send the
		// statement. SafeToRetry alone proves nothing: pgx also reports it for
		// "conn closed", which is what it returns for a COMMIT it did send when
		// the connection is lost before the answer.
		return true
	}
	var answer *pgconn.PgError
	if !errors.As(err, &answer) {
		return false
	}
	severity := answer.SeverityUnlocalized
	if severity == "" {
		severity = answer.Severity
	}
	// ERROR ends the statement and rolls its transaction back. FATAL and PANIC
	// end the process, which can happen at any point of it. The two codes are
	// a connection failure and "statement completion unknown", which a proxy
	// can report as an ordinary error.
	return severity == "ERROR" && !strings.HasPrefix(answer.Code, "08") && answer.Code != "40003"
}
