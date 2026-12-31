// SPDX-License-Identifier: Apache-2.0

package dbswitch

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/dockerx"
)

const prefix = "docker compose --project-directory /p -f /p/docker-compose.yml exec -T app-db psql -v ON_ERROR_STOP=1 -U bh -d bhdb -tAc "

func newStore(fake *dockerx.FakeRunner) Store {
	return Store{
		Compose:  dockerx.Compose{Runner: fake, File: "/p/docker-compose.yml", ProjectDir: "/p"},
		Service:  "app-db",
		User:     "bh",
		Database: "bhdb",
	}
}

func TestReadPresent(t *testing.T) {
	fake := &dockerx.FakeRunner{Outputs: map[string][]byte{
		prefix + readSQL: []byte("neo4j\n"),
	}}
	driver, present, err := newStore(fake).Read(context.Background())
	if err != nil || !present || driver != "neo4j" {
		t.Fatalf("got driver=%q present=%v err=%v", driver, present, err)
	}
}

func TestReadAbsentRowAndMissingTable(t *testing.T) {
	fake := &dockerx.FakeRunner{Outputs: map[string][]byte{prefix + readSQL: []byte("")}}
	if _, present, err := newStore(fake).Read(context.Background()); err != nil || present {
		t.Fatalf("empty output should mean absent: present=%v err=%v", present, err)
	}
	fake = &dockerx.FakeRunner{Errors: map[string]error{
		prefix + readSQL: errors.New(`ERROR:  relation "database_switch" does not exist`),
	}}
	if _, present, err := newStore(fake).Read(context.Background()); err != nil || present {
		t.Fatalf("missing table should mean absent: present=%v err=%v", present, err)
	}
	fake = &dockerx.FakeRunner{Errors: map[string]error{
		prefix + readSQL: errors.New(`FATAL:  database "bhdb" does not exist`),
	}}
	if _, present, err := newStore(fake).Read(context.Background()); err == nil {
		t.Fatalf("database not found should propagate error, got present=%v", present)
	}
}

// TestLookupTellsAMissingTableFromAMissingRow pins the difference Read does not
// make: BloodHound creates the table whenever it starts, so without one it has
// never started on this database, while a table with no row is an ordinary
// deployment that goes by its configured driver.
func TestLookupTellsAMissingTableFromAMissingRow(t *testing.T) {
	for _, c := range []struct {
		name    string
		out     string
		err     error
		driver  string
		present bool
		table   bool
		fails   bool
	}{
		{name: "a row", out: "pg\n", driver: "pg", present: true, table: true},
		{name: "no row", out: "\n", table: true},
		{name: "no table", err: errors.New(`ERROR:  relation "database_switch" does not exist`)},
		{name: "no answer", err: errors.New("connection refused"), fails: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			fake := &dockerx.FakeRunner{Outputs: map[string][]byte{}, Errors: map[string]error{}}
			if c.err != nil {
				fake.Errors[prefix+readSQL] = c.err
			} else {
				fake.Outputs[prefix+readSQL] = []byte(c.out)
			}
			driver, present, table, err := newStore(fake).Lookup(context.Background())
			if driver != c.driver || present != c.present || table != c.table || (err != nil) != c.fails {
				t.Errorf("driver %q, row %v, table %v, error %v; want %+v", driver, present, table, err, c)
			}
		})
	}
}

func TestSetUpserts(t *testing.T) {
	fake := &dockerx.FakeRunner{Outputs: map[string][]byte{
		prefix + setSQL("bloodtrail"): []byte("INSERT 0 1\n"),
	}}
	if err := newStore(fake).Set(context.Background(), "bloodtrail"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(setSQL("bloodtrail"), "create table if not exists database_switch") {
		t.Fatalf("Set must create the table if missing: %s", setSQL("bloodtrail"))
	}
}

func TestSetRejectsUnsafeDriverName(t *testing.T) {
	if err := newStore(&dockerx.FakeRunner{}).Set(context.Background(), "x'; drop table users; --"); err == nil {
		t.Fatal("expected validation error")
	}
}

func TestCountGraph(t *testing.T) {
	fake := &dockerx.FakeRunner{Outputs: map[string][]byte{
		prefix + countSQL: []byte("1234|56789\n"),
	}}
	nodes, edges, err := newStore(fake).CountGraph(context.Background())
	if err != nil || nodes != 1234 || edges != 56789 {
		t.Fatalf("got %d %d %v", nodes, edges, err)
	}
}

func TestDeleteTolerantOfMissingTable(t *testing.T) {
	fake := &dockerx.FakeRunner{Errors: map[string]error{
		prefix + "delete from database_switch": errors.New(`ERROR:  relation "database_switch" does not exist`),
	}}
	if err := newStore(fake).Delete(context.Background()); err != nil {
		t.Fatalf("missing table should not error: %v", err)
	}
	fake = &dockerx.FakeRunner{Outputs: map[string][]byte{
		prefix + "delete from database_switch": []byte("DELETE 1\n"),
	}}
	if err := newStore(fake).Delete(context.Background()); err != nil {
		t.Fatalf("successful delete should not error: %v", err)
	}
}

func TestCountGraphMissingTableIsZero(t *testing.T) {
	fake := &dockerx.FakeRunner{Errors: map[string]error{
		prefix + countSQL: errors.New(`ERROR:  relation "node" does not exist`),
	}}
	nodes, edges, err := newStore(fake).CountGraph(context.Background())
	if err != nil || nodes != 0 || edges != 0 {
		t.Fatalf("missing table should return 0,0,nil got %d %d %v", nodes, edges, err)
	}
}

func TestClearGraphTruncatesBothTables(t *testing.T) {
	fake := &dockerx.FakeRunner{Outputs: map[string][]byte{
		prefix + clearSQL: []byte("TRUNCATE TABLE\n"),
	}}
	if err := newStore(fake).ClearGraph(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(clearSQL, "edge") || !strings.Contains(clearSQL, "node") {
		t.Fatalf("both graph tables must be truncated together: %s", clearSQL)
	}
}

func TestClearGraphTolerantOfMissingTables(t *testing.T) {
	fake := &dockerx.FakeRunner{Errors: map[string]error{
		prefix + clearSQL: errors.New(`ERROR:  relation "node" does not exist`),
	}}
	if err := newStore(fake).ClearGraph(context.Background()); err != nil {
		t.Fatalf("missing tables should not error: %v", err)
	}
	fake = &dockerx.FakeRunner{Errors: map[string]error{
		prefix + clearSQL: errors.New(`ERROR:  permission denied for table node`),
	}}
	if err := newStore(fake).ClearGraph(context.Background()); err == nil {
		t.Fatal("other failures must propagate")
	}
}

// TestClearGraphEndsTheWatermarkLineage pins that the truncate and the end of
// BloodTrail's watermark lineage travel as one psql statement string, which
// PostgreSQL runs as one transaction: there is no moment at which the graph
// is emptied while a saved snapshot file still matches the lineage.
func TestClearGraphEndsTheWatermarkLineage(t *testing.T) {
	if !strings.HasPrefix(clearSQL, "truncate table edge, node; ") || !strings.HasSuffix(clearSQL, endLineageSQL) {
		t.Fatalf("the clear must truncate and then end the lineage in one statement string: %s", clearSQL)
	}
	fake := &dockerx.FakeRunner{Outputs: map[string][]byte{prefix + clearSQL: []byte("TRUNCATE TABLE\nDO\n")}}
	if err := newStore(fake).ClearGraph(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(fake.Calls) != 1 {
		t.Fatalf("the clear took %d psql calls, want exactly one (one transaction):\n%s", len(fake.Calls), strings.Join(fake.Calls, "\n"))
	}
}

func TestEndWatermarkLineage(t *testing.T) {
	fake := &dockerx.FakeRunner{Outputs: map[string][]byte{prefix + endLineageSQL: []byte("DO\n")}}
	if err := newStore(fake).EndWatermarkLineage(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// A failure has to reach the installer, which must not start BloodTrail
	// while every saved snapshot file still matches the lineage.
	fake = &dockerx.FakeRunner{Errors: map[string]error{
		prefix + endLineageSQL: errors.New(`ERROR:  permission denied for table bloodtrail_watermark`),
	}}
	if err := newStore(fake).EndWatermarkLineage(context.Background()); err == nil {
		t.Fatal("a failed statement must propagate")
	}
}

func TestCountGraphOtherErrorsPropagate(t *testing.T) {
	fake := &dockerx.FakeRunner{Errors: map[string]error{
		prefix + countSQL: errors.New(`FATAL:  role "bh" does not exist`),
	}}
	_, _, err := newStore(fake).CountGraph(context.Background())
	if err == nil {
		t.Fatal("role not found should propagate error")
	}
}

func TestHasWatermark(t *testing.T) {
	for out, want := range map[string]bool{"t\n": true, "f\n": false} {
		fake := &dockerx.FakeRunner{Outputs: map[string][]byte{prefix + watermarkSQL: []byte(out)}}
		got, err := newStore(fake).HasWatermark(context.Background())
		if err != nil || got != want {
			t.Fatalf("HasWatermark on %q = %v, %v; want %v", out, got, err, want)
		}
	}
	fake := &dockerx.FakeRunner{Outputs: map[string][]byte{prefix + watermarkSQL: []byte("maybe\n")}}
	if _, err := newStore(fake).HasWatermark(context.Background()); err == nil {
		t.Fatal("an answer that is neither t nor f must be an error, not a guess")
	}
	fake = &dockerx.FakeRunner{Errors: map[string]error{prefix + watermarkSQL: errors.New("connection refused")}}
	if _, err := newStore(fake).HasWatermark(context.Background()); err == nil {
		t.Fatal("a failed query must be an error")
	}
}

func TestMarkMigrationStarted(t *testing.T) {
	fake := &dockerx.FakeRunner{Outputs: map[string][]byte{prefix + markMigrationSQL: []byte("INSERT 0 1\n")}}
	if err := newStore(fake).MarkMigrationStarted(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(markMigrationSQL, "create table if not exists bloodtrail_migration") {
		t.Fatalf("the marker statement must create its table: %s", markMigrationSQL)
	}
}

func TestMigrationPending(t *testing.T) {
	for out, want := range map[string]bool{"1\n": true, "0\n": false} {
		fake := &dockerx.FakeRunner{Outputs: map[string][]byte{prefix + migrationPendingSQL: []byte(out)}}
		got, err := newStore(fake).MigrationPending(context.Background())
		if err != nil || got != want {
			t.Fatalf("MigrationPending on %q = %v, %v; want %v", out, got, err, want)
		}
	}
	// No table: no install from this release has started a migration here.
	fake := &dockerx.FakeRunner{Errors: map[string]error{prefix + migrationPendingSQL: errors.New(`ERROR:  relation "bloodtrail_migration" does not exist`)}}
	if got, err := newStore(fake).MigrationPending(context.Background()); err != nil || got {
		t.Fatalf("a missing table = %v, %v; want false", got, err)
	}
	fake = &dockerx.FakeRunner{Errors: map[string]error{prefix + migrationPendingSQL: errors.New("connection refused")}}
	if _, err := newStore(fake).MigrationPending(context.Background()); err == nil {
		t.Fatal("a failed query must be an error, not \"no migration\"")
	}
	fake = &dockerx.FakeRunner{Outputs: map[string][]byte{prefix + migrationPendingSQL: []byte("lots\n")}}
	if _, err := newStore(fake).MigrationPending(context.Background()); err == nil {
		t.Fatal("an answer that is not a count must be an error")
	}
}

// TestSetEndingMigrationIsOneStatement pins that the driver row and the
// marker change in one psql -c string, which PostgreSQL runs as one
// transaction: the row never names BloodTrail while the marker still says
// the migration is unfinished, nor the other way round.
func TestSetEndingMigrationIsOneStatement(t *testing.T) {
	want := setSQL("bloodtrail") + "; " + endMigrationSQL
	fake := &dockerx.FakeRunner{Outputs: map[string][]byte{prefix + want: []byte("DELETE 1\n")}}
	if err := newStore(fake).SetEndingMigration(context.Background(), "bloodtrail"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(fake.Calls) != 1 {
		t.Fatalf("expected one statement, got %v", fake.Calls)
	}
	if err := newStore(fake).SetEndingMigration(context.Background(), "x'; drop table node; --"); err == nil {
		t.Fatal("an unsafe driver name must be refused")
	}
}

func TestSchemaVersion(t *testing.T) {
	for out, want := range map[string]int64{"20261123153001\n": 20261123153001, "\n": 0, "none\n": 0} {
		fake := &dockerx.FakeRunner{Outputs: map[string][]byte{prefix + schemaVersionSQL: []byte(out)}}
		got, err := newStore(fake).SchemaVersion(context.Background())
		if got != want || (err == nil) != (want != 0) {
			t.Errorf("%q gives %d, %v; want %d", out, got, err, want)
		}
	}
	fake := &dockerx.FakeRunner{Errors: map[string]error{prefix + schemaVersionSQL: errors.New(`ERROR:  relation "goose_db_version" does not exist`)}}
	if got, err := newStore(fake).SchemaVersion(context.Background()); err == nil {
		t.Errorf("no record gives %d; want an error", got)
	}
}
