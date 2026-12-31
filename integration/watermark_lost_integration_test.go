// SPDX-License-Identifier: Apache-2.0

//go:build integration

package integration

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/specterops/dawgs/graph"

	bloodtrail "github.com/MihhailSokolov/BloodTrail"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestLosingTheWatermarkCostsOneRebuild drops the watermark row, or its whole
// table, under a running driver and keeps writing: the first write falls back
// and the rebuild that follows makes the row again, so every later write is
// applied to the replica like any other.
func TestLosingTheWatermarkCostsOneRebuild(t *testing.T) {
	for _, loss := range []struct{ name, sql string }{
		{"row deleted", "delete from bloodtrail_watermark"},
		{"table dropped", "drop table bloodtrail_watermark"},
	} {
		t.Run(loss.name, func(t *testing.T) {
			d, db, buf, ctx := openApplyDriver(t)
			waitForBootRebuildCounted(t, d, "after opening the driver")
			eng := bloodtrail.TestingEngine(d)
			_, pool := graphtest.OpenPG(t, graphtest.PGAvailable(t))
			rebuilds := eng.RebuildCount()

			if _, err := pool.Exec(ctx, loss.sql); err != nil {
				t.Fatalf("%s: %v", loss.sql, err)
			}
			const writes = 10
			for i := range writes {
				if err := db.WriteTransaction(ctx, func(tx graph.Transaction) error {
					_, err := tx.CreateNode(graph.NewProperties().Set("objectid", fmt.Sprintf("lost-%d", i)), applyRunNodeKind)
					return err
				}); err != nil {
					t.Fatalf("write %d: %v", i, err)
				}
				deadline := time.Now().Add(20 * time.Second)
				for _, serving := eng.Fresh(); !serving; _, serving = eng.Fresh() {
					if time.Now().After(deadline) {
						t.Fatalf("not serving again 20 s after write %d:\n%s", i, buf.String())
					}
					time.Sleep(5 * time.Millisecond)
				}
			}
			if got := eng.RebuildCount() - rebuilds; got != 1 {
				t.Errorf("%d writes after the loss cost %d rebuilds, want 1", writes, got)
			}
			if got := strings.Count(buf.String(), "watermark bump failed"); got != 1 {
				t.Errorf("%d bumps failed, want only the first", got)
			}
			if !eng.WatermarkTrusted(ctx) {
				t.Errorf("the counter is still not trusted after the rebuild:\n%s", buf.String())
			}
			requireMarkerDelta(t, buf, builderServedMarker, 1, "every write is in the replica",
				func() int64 { return nodeCountByKind(t, ctx, db, applyRunNodeKind) }, writes)
		})
	}
}
