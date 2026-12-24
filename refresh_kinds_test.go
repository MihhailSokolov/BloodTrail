// SPDX-License-Identifier: Apache-2.0

package bloodtrail

import (
	"context"
	"errors"
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/engine"
)

// refreshKindsBackend is a pgBackend whose RefreshKinds returns err; every
// other method is unused and panics through the nil embedded interface.
type refreshKindsBackend struct {
	pgBackend
	err   error
	calls int
}

func (b *refreshKindsBackend) RefreshKinds(context.Context) error {
	b.calls++
	return b.err
}

// TestRefreshKindsReturnsTheDriversOwnResult: callers match on the embedded
// driver's error, so it comes back as it is, whatever the engine finds. An
// engine that is off, or serves nothing yet, has nothing to compare: with no
// pool behind it, a query would panic here.
func TestRefreshKindsReturnsTheDriversOwnResult(t *testing.T) {
	for _, cfg := range []engine.Config{{}, {Enabled: true}} {
		for _, want := range []error{nil, errors.New("no kinds today")} {
			backend := &refreshKindsBackend{err: want}
			d := &Driver{engine: engine.New(nil, nil, cfg), pgOverride: backend}
			if err := d.RefreshKinds(context.Background()); err != want {
				t.Errorf("engine enabled %v: RefreshKinds = %v, want %v", cfg.Enabled, err, want)
			}
			if backend.calls != 1 {
				t.Errorf("engine enabled %v: the embedded driver's RefreshKinds ran %d times, want 1", cfg.Enabled, backend.calls)
			}
		}
	}
}
