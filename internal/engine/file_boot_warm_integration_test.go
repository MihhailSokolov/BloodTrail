// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestSnapshotFileBaseIsWarmedOutsideApplyMu: the base a snapshot-file boot
// reads is warmed before the adoption attempt takes applyMu -- which every
// write arriving during the boot takes too -- and it is that base which is
// adopted.
func TestSnapshotFileBaseIsWarmedOutsideApplyMu(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	dir := t.TempDir()
	seedFileBootSnapshot(t, ctx, pgDriver, pool, dir)

	eng, buf := newLogCapturingEngine(pgDriver, pool, dir)
	defer stopEngineAndCloseWritePool(eng)
	warmed := watchWarmNewBase(t, eng)
	eng.captureStartState(ctx)
	if !eng.tryLoadSnapshotFile(ctx) {
		t.Fatalf("the snapshot file was not adopted:\n%s", buf.String())
	}
	if warmed.Load() == nil || eng.snap.Load().Base() != warmed.Load() {
		t.Fatal("the file boot did not warm the base it adopted before taking applyMu")
	}
}
