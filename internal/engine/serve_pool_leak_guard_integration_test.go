// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// This file does for the serving path's own pool (serveReadPool) what
// write_pool_leak_guard_integration_test.go does for the write path's: every
// pool created through newServeReadPool while a test runs is closed when that
// test ends, from the fixture every test here that touches PostgreSQL starts
// with (graphtest.PGAvailable). Production closes it through Driver.Close;
// tests build Engines directly and drop them.

func init() { graphtest.OnPGTest(trackServeReadPools) }

var (
	// serveTrackMu guards serveTrackScopes and every scope's pools: a pool
	// can be created from any goroutine of the test (concurrent readers).
	serveTrackMu     sync.Mutex
	serveTrackScopes []*serveReadPoolScope

	// serveTrackOnce installs the newServeReadPool wrapper once, before the
	// first tracked test runs, so the var is never written while a goroutine
	// an earlier test left behind could be reading it.
	serveTrackOnce sync.Once
)

// serveReadPoolScope collects the serving-path pools created while one test
// (or subtest) is the innermost tracked one.
type serveReadPoolScope struct {
	pools []*pgxpool.Pool
}

// trackServeReadPools makes every serving-path pool created from here until
// t ends close when t ends. Scopes nest exactly as trackWritePathPools'
// do, and the close runs on a goroutine for the same reason.
func trackServeReadPools(t *testing.T) {
	serveTrackOnce.Do(func() {
		create := newServeReadPool
		newServeReadPool = func(ctx context.Context, cfg *pgxpool.Config) (*pgxpool.Pool, error) {
			pool, err := create(ctx, cfg)
			if err != nil {
				return nil, err
			}
			serveTrackMu.Lock()
			if n := len(serveTrackScopes); n > 0 {
				serveTrackScopes[n-1].pools = append(serveTrackScopes[n-1].pools, pool)
			}
			serveTrackMu.Unlock()
			return pool, nil
		}
	})

	scope := &serveReadPoolScope{}
	serveTrackMu.Lock()
	serveTrackScopes = append(serveTrackScopes, scope)
	serveTrackMu.Unlock()

	t.Cleanup(func() {
		serveTrackMu.Lock()
		for i := len(serveTrackScopes) - 1; i >= 0; i-- {
			if serveTrackScopes[i] == scope {
				serveTrackScopes = append(serveTrackScopes[:i], serveTrackScopes[i+1:]...)
				break
			}
		}
		pools := scope.pools
		scope.pools = nil
		serveTrackMu.Unlock()

		for _, pool := range pools {
			go pool.Close()
		}
	})
}
