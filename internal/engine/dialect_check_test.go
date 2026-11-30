// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"testing"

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
