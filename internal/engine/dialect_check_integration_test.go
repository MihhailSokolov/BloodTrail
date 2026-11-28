// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// otherDialect is the vetted dialect d is not.
func otherDialect(t *testing.T, d dialect.Dialect) dialect.Dialect {
	t.Helper()
	switch d {
	case dialect.Legacy:
		return dialect.V1
	case dialect.V1:
		return dialect.Legacy
	default:
		t.Fatalf("the test binary's dawgs maps to dialect %s: nothing to confirm", d)
		return dialect.Unknown
	}
}

// TestCheckDialectConfirmsLinked: every probe agrees with the dialect the version table picked for
// the dawgs this test binary links, so the self-check passes and the engine stays on.
func TestCheckDialectConfirmsLinked(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, _ := graphtest.OpenPG(t, dsn)

	linked := graphtest.TestDialect()
	otherDialect(t, linked)
	version, _ := dialect.LinkedDawgsVersion()
	for _, o := range observeDialect(ctx, pgDriver) {
		t.Logf("dawgs %s: %s: observed %s -> %s", version, o.probe, o.observed, o.verdict)
	}

	if mismatches := CheckDialect(ctx, pgDriver, linked); len(mismatches) != 0 {
		t.Fatalf("CheckDialect(%s) under dawgs %s = %d mismatches, want none:\n%s",
			linked, version, len(mismatches), strings.Join(mismatches, "\n"))
	}
}

// TestCheckDialectCatchesWrongTable: a version table that maps the linked dawgs to the other
// dialect is caught by several independent probes, each naming what it observed.
func TestCheckDialectCatchesWrongTable(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, _ := graphtest.OpenPG(t, dsn)

	wrong := otherDialect(t, graphtest.TestDialect())
	mismatches := CheckDialect(ctx, pgDriver, wrong)
	t.Logf("CheckDialect(%s):\n%s", wrong, strings.Join(mismatches, "\n"))
	if len(mismatches) < 2 {
		t.Fatalf("CheckDialect(%s) = %d mismatches, want at least 2:\n%s",
			wrong, len(mismatches), strings.Join(mismatches, "\n"))
	}
	for _, m := range mismatches {
		if !strings.Contains(m, "observed") {
			t.Errorf("mismatch %q does not name the observed value", m)
		}
	}
}

// TestCheckDialectFailsClosedWithoutPostgreSQL: a self-check that cannot reach PostgreSQL cannot
// confirm the dialect, so the value probes report mismatches rather than passing silently.
func TestCheckDialectFailsClosedWithoutPostgreSQL(t *testing.T) {
	mismatches := CheckDialect(context.Background(), pg.NewDriver(size.Gibibyte, unreachableEnginePool(t)), graphtest.TestDialect())
	if len(mismatches) < 2 {
		t.Fatalf("CheckDialect against an unreachable PostgreSQL = %d mismatches, want at least 2 (the value probes):\n%s",
			len(mismatches), strings.Join(mismatches, "\n"))
	}
}

// TestDialectValueProbesSeeTheCypherDecodePath pins the value probes to the decode path a served
// answer is compared against. The probes read constants through tx.Raw; a cypher property read
// through tx.Query must decode to exactly the same Go values. Both go through the pooled
// connection's JSON codecs (dawgs v1.0 installs number-preserving ones) and dawgs' queryResult
// (dawgs v0.x re-decodes a JSON string that looks like JSON), and the two dialects disagree on
// both.
func TestDialectValueProbesSeeTheCypherDecodePath(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, _ := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	integer, text, err := probeJSONValues(ctx, pgDriver)
	if err != nil {
		t.Fatalf("probeJSONValues: %v", err)
	}

	var wantInteger, wantText any
	switch graphtest.TestDialect() {
	case dialect.Legacy:
		wantInteger, wantText = float64(5), []any{float64(1)}
	case dialect.V1:
		wantInteger, wantText = int64(5), "[1]"
	default:
		t.Fatalf("unvetted dialect %s", graphtest.TestDialect())
	}
	if !reflect.DeepEqual(integer, wantInteger) || !reflect.DeepEqual(text, wantText) {
		t.Fatalf("probe values = (%T %v, %T %v), want (%T %v, %T %v)",
			integer, integer, text, text, wantInteger, wantInteger, wantText, wantText)
	}

	kind := graph.StringKind("DialectProbeNode")
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		_, err := tx.CreateNode(graph.AsProperties(map[string]any{"x": 5, "s": "[1]"}), kind)
		return err
	}); err != nil {
		t.Fatalf("create node: %v", err)
	}

	var cypherInteger, cypherText any
	if err := pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
		result := tx.Query(`MATCH (n:DialectProbeNode) RETURN n.x, n.s`, nil)
		defer result.Close()
		if !result.Next() {
			if err := result.Error(); err != nil {
				return err
			}
			return fmt.Errorf("no row")
		}
		values := result.Values()
		if len(values) != 2 {
			return fmt.Errorf("%d columns, want 2", len(values))
		}
		cypherInteger, cypherText = values[0], values[1]
		return result.Error()
	}); err != nil {
		t.Fatalf("cypher read: %v", err)
	}
	if !reflect.DeepEqual(cypherInteger, integer) || !reflect.DeepEqual(cypherText, text) {
		t.Fatalf("cypher read = (%T %v, %T %v), want the probe's (%T %v, %T %v)",
			cypherInteger, cypherInteger, cypherText, cypherText, integer, integer, text, text)
	}
}
