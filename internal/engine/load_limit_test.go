// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"errors"
	"fmt"
	"strings"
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

// TestLoadOfAnUnholdablePropertyWaitsTheLongInterval: a property no snapshot
// can hold fails every load of the same graph alike, so it waits as a graph
// past a limit does, through every wrapping between ParseProps and the loop.
func TestLoadOfAnUnholdablePropertyWaitsTheLongInterval(t *testing.T) {
	_, number := snapshot.ParseProps([]byte(`{"v":1` + strings.Repeat("0", 400) + `}`))
	_, bag := snapshot.ParseProps([]byte(`["not an object"]`))
	for name, err := range map[string]error{"a number past float64": number, "a bag that is no object": bag} {
		if err == nil {
			t.Fatalf("%s: ParseProps accepted it", name)
		}
		e := &Engine{}
		err = fmt.Errorf("engine: RebuildNow: %w", fmt.Errorf("engine: LoadSnapshot: add node: databaseID 7: %w", err))
		if wait, next := e.loadRetryDelayAfter(err, fallbackRetryInterval); wait != fallbackBudgetRetryInterval || next != fallbackRetryInterval {
			t.Errorf("%s: wait %v and backoff %v, want %v and %v", name, wait, next, fallbackBudgetRetryInterval, fallbackRetryInterval)
		}
	}
}
