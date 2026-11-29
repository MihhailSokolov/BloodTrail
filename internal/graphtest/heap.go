// SPDX-License-Identifier: Apache-2.0

package graphtest

import (
	"context"
	"runtime"
	"sync"
	"time"
)

// HeapGrowthUnder runs fn with a context that is cancelled once the heap has grown more than
// ceiling bytes past where it started, and returns the most it grew. A test of a budget that must
// stop a runaway computation runs that computation under it: if the budget fails, the
// computation's own context check stops it at the ceiling and the test fails on its result, rather
// than the machine running out of memory. Like TestDialect it carries no integration build tag.
func HeapGrowthUnder(ceiling uint64, fn func(ctx context.Context)) (peak uint64) {
	runtime.GC()
	var start runtime.MemStats
	runtime.ReadMemStats(&start)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		for {
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			if ms.HeapAlloc > start.HeapAlloc && ms.HeapAlloc-start.HeapAlloc > peak {
				peak = ms.HeapAlloc - start.HeapAlloc
			}
			if peak > ceiling {
				cancel()
			}
			select {
			case <-done:
				return
			case <-tick.C:
			}
		}
	}()
	fn(ctx)
	close(done)
	wg.Wait()
	return peak
}
