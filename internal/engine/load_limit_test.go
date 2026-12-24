// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"errors"
	"fmt"
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// TestLoadPastASnapshotLimitWaitsTheLongInterval: a graph with more property
// names than a snapshot can index fails every load alike, so the load loops
// wait for it as they do for one over the memory limit, not on the backoff
// that would load the whole graph again every 30 s.
func TestLoadPastASnapshotLimitWaitsTheLongInterval(t *testing.T) {
	var b snapshot.Builder
	var err error
	for i := 0; err == nil && i <= 1<<16; i++ {
		err = b.AddNode(uint64(i+1), nil, fmt.Appendf(nil, `{"name%d":1}`, i))
	}
	if err == nil {
		t.Fatal("a snapshot took more property names than it can index")
	}

	e := &Engine{}
	wait, next := e.loadRetryDelayAfter(fmt.Errorf("engine: RebuildNow: %w", err), fallbackRetryInterval)
	if wait != fallbackBudgetRetryInterval || next != fallbackRetryInterval {
		t.Errorf("after %v: wait %v and backoff %v, want %v and %v", err, wait, next, fallbackBudgetRetryInterval, fallbackRetryInterval)
	}
	if wait, _ := e.loadRetryDelayAfter(errors.New("connection refused"), fallbackRetryInterval); wait != fallbackRetryInterval {
		t.Errorf("after an error a retry can end: wait %v, want %v", wait, fallbackRetryInterval)
	}
}
