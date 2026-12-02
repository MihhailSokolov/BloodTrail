// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"sync"
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// This file does for the clean point's exporter connection
// (snapshotExporter) what serve_pool_leak_guard_integration_test.go does for
// the serving path's pool: every engine whose exporter opened a connection
// while a test ran has it closed when that test ends. Production closes it
// through Driver.Close (CloseServeReadPool); tests build Engines directly and
// drop them, and an exporter left open would hold a snapshot, idle in
// transaction, for the rest of the package's run.

func init() { graphtest.OnPGTest(trackSnapshotExporters) }

var (
	exporterTrackMu     sync.Mutex
	exporterTrackScopes []*snapshotExporterScope
	exporterTrackOnce   sync.Once
)

// snapshotExporterScope collects the engines whose exporters opened a
// connection while one test (or subtest) was the innermost tracked one.
type snapshotExporterScope struct {
	engines []*Engine
}

// trackSnapshotExporters makes every exporter connection opened from here
// until t ends close when t ends. Scopes nest as trackServeReadPools' do.
func trackSnapshotExporters(t *testing.T) {
	exporterTrackOnce.Do(func() {
		trackSnapshotExporter = func(e *Engine) {
			exporterTrackMu.Lock()
			defer exporterTrackMu.Unlock()
			if n := len(exporterTrackScopes); n > 0 {
				exporterTrackScopes[n-1].engines = append(exporterTrackScopes[n-1].engines, e)
			}
		}
	})

	scope := &snapshotExporterScope{}
	exporterTrackMu.Lock()
	exporterTrackScopes = append(exporterTrackScopes, scope)
	exporterTrackMu.Unlock()

	t.Cleanup(func() {
		exporterTrackMu.Lock()
		for i := len(exporterTrackScopes) - 1; i >= 0; i-- {
			if exporterTrackScopes[i] == scope {
				exporterTrackScopes = append(exporterTrackScopes[:i], exporterTrackScopes[i+1:]...)
				break
			}
		}
		engines := scope.engines
		scope.engines = nil
		exporterTrackMu.Unlock()

		for _, e := range engines {
			e.closeSnapshotExporter()
		}
	})
}
