// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// limitPause spaces out the loads that writes over cfg.MemoryLimit cause.
//
// A write whose delta takes the view over the limit enters fallback, and the
// load that ends it folds the delta into the base, which may well make it fit.
// So the first such load runs at once. But when the limit leaves less room
// above the base than an ordinary write needs, the next write trips it again,
// and every write would cost a load of the whole graph. So there is at most
// one such load per fallbackBudgetRetryInterval, as for a load that was itself
// refused over the limit.
//
// The pause is state the rebuild loops ask for before each load
// (waitOutLimitPause), rather than a delay before a loop is started: whichever
// loop runs, and whoever relaunched it, keeps to it.
//
// Its times are compared only with each other and carry Go's monotonic
// reading, so a change of the clock does not reach them. The zero value is
// ready to use.
type limitPause struct {
	mu sync.Mutex

	// lastLoad is when the last load that a trip of the limit caused began;
	// zero before the first.
	lastLoad time.Time

	// until is when the next one may begin, and ended is closed when the
	// pause ends before that. Both are zero while there is no pause.
	until time.Time
	ended chan struct{}

	// lastTold is when an operator was last told of a pause.
	lastTold time.Time
}

// trip records that a write has gone over the limit. It returns how long the
// load that ends the fallback has to wait, 0 for not at all, and whether the
// operator is to be told: at most once per refusalLogInterval.
func (p *limitPause) trip() (wait time.Duration, tell bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	if p.lastLoad.IsZero() || now.Sub(p.lastLoad) >= fallbackBudgetRetryInterval {
		p.lastLoad = now
		return 0, false
	}
	if p.until.IsZero() {
		p.until = p.lastLoad.Add(fallbackBudgetRetryInterval)
		p.ended = make(chan struct{})
	}
	if tell = p.lastTold.IsZero() || now.Sub(p.lastTold) >= refusalLogInterval; tell {
		p.lastTold = now
	}
	return p.until.Sub(now), tell
}

// end ends a pause early: something other than the limit asks for a load, or
// an adoption has made the one being waited for unnecessary.
func (p *limitPause) end() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.until.IsZero() {
		close(p.ended)
		p.until, p.ended = time.Time{}, nil
	}
}

// remaining returns how much of a pause is left, and a channel that is closed
// if it ends early. Once nothing is left the pause is over and the load that
// waited for it begins, which is what the next one is measured from.
func (p *limitPause) remaining() (time.Duration, <-chan struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.until.IsZero() {
		return 0, nil
	}
	now := time.Now()
	if left := p.until.Sub(now); left > 0 {
		return left, p.ended
	}
	p.lastLoad = now
	p.until, p.ended = time.Time{}, nil
	return 0, nil
}

// waitOutLimitPause is what both rebuild loops call right before a load. false
// means there is no pause, and the load may begin. true means it waited for one
// to end, be it because the time was up, because it was ended early, or because
// ctx or the engine's own context ended: the loop then has to start over with
// its checks, as anything may have changed meanwhile.
func (e *Engine) waitOutLimitPause(ctx context.Context) bool {
	left, ended := e.limitPause.remaining()
	if left <= 0 {
		return false
	}
	timer := time.NewTimer(left)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-e.bgCtx.Done():
	case <-ended:
	case <-timer.C:
	}
	return true
}

// enterFallbackOverLimit is enterFallback for a write whose view needs more
// than cfg.MemoryLimit: the one reason whose load may have to wait
// (limitPause). While it does, PostgreSQL answers every query, as in any
// fallback. Callers hold applyMu.
func (e *Engine) enterFallbackOverLimit(ctx context.Context, viewBytes uint64) {
	limit := uint64(e.cfg.MemoryLimit)
	// Before the fallback: a loop that is already running must not find the
	// one without the other.
	wait, tell := e.limitPause.trip()
	e.fallBack(ctx, fmt.Sprintf("applied view exceeds memory limit (%d > %d bytes)", viewBytes, limit))
	if tell {
		e.cfg.Log.WarnContext(ctx, "bloodtrail: the memory limit leaves too little room for writes; PostgreSQL answers every query until the next load",
			slog.Uint64("needed", viewBytes),
			slog.Uint64("limit", limit),
			slog.Duration("next_load_in", wait),
			slog.String("hint", memoryLimitHint),
		)
	}
}
