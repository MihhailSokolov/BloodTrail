// SPDX-License-Identifier: Apache-2.0

// Package dbswitch reads and writes BloodHound's database_switch table, which
// names the active graph driver and overrides the bhe_graph_driver setting.
package dbswitch

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/MihhailSokolov/BloodTrail/internal/dockerx"
)

const (
	readSQL  = "select driver from database_switch limit 1"
	countSQL = "select (select count(*) from node) || '|' || (select count(*) from edge)"
	// clearSQL ends the watermark lineage in the same statement string, and
	// so the same transaction (psql -c runs the whole string as one), as the
	// truncate: a graph emptied behind BloodTrail's back must never leave a
	// lineage behind that a saved snapshot file still matches.
	clearSQL = "truncate table edge, node; " + endLineageSQL
)

// endLineageSQL ends BloodTrail's watermark lineage, if BloodTrail ever ran
// against this database (internal/engine's watermark.go, at
// watermarkLineageDDL, has the protocol): a fresh random lineage replaces the
// current one, so no snapshot file saved before this statement names the
// lineage PostgreSQL is in afterwards, and the next BloodTrail boot refuses
// every such file and rebuilds from PostgreSQL instead.
//
// The counter is bumped too, for an engine that predates lineages: a table
// without the lineage column was last run by one, and to it an advance
// nothing will ever account for is what refuses the file. A newer engine
// refuses on the lineage alone and ignores the bump.
//
// A database without the table is left untouched: BloodTrail never ran
// there, and the engine gives the table it creates a lineage of its own.
//
// The table and its columns are the engine's (watermarkDDL and
// watermarkLineageDDL), named again here because this package cannot import
// the engine without pulling it into the command-line tool. What keeps the
// two spellings together is the engine's lineage_integration_test.go, which
// runs this very statement, through Store, against a table the engine
// created, and requires the next boot to refuse the file it ends; this
// package's own integration test covers the table older engines left.
//
// One line, like every statement here, so an error echoing the command
// stays readable.
const endLineageSQL = "do $$ begin " +
	"if to_regclass('bloodtrail_watermark') is null then return; end if; " +
	"update bloodtrail_watermark set counter = counter + 1, updated_at = now() where id = 1; " +
	"if exists (select 1 from pg_attribute where attrelid = to_regclass('bloodtrail_watermark') and attname = 'lineage' and not attisdropped) then " +
	"update bloodtrail_watermark set lineage = gen_random_uuid() where id = 1; " +
	"end if; end $$"

var driverNamePattern = regexp.MustCompile(`^[a-z0-9+_-]{1,32}$`)

const schemaVersionSQL = "select max(version_id) from goose_db_version where is_applied"

func setSQL(driver string) string {
	return "create table if not exists database_switch (driver text not null, primary key(driver)); " +
		"delete from database_switch; insert into database_switch (driver) values ('" + driver + "')"
}

// isMissingRelation checks if an error is specifically about a missing relation (table).
// It returns true only for errors matching `relation "<name>" does not exist` where
// name is one of the provided relation names (case-sensitive).
func isMissingRelation(err error, relations ...string) bool {
	if err == nil {
		return false
	}
	errStr := err.Error()
	for _, rel := range relations {
		if strings.Contains(errStr, fmt.Sprintf(`relation "%s" does not exist`, rel)) {
			return true
		}
	}
	return false
}

// Store runs psql inside the application database container.
type Store struct {
	Compose  dockerx.Compose
	Service  string
	User     string
	Database string
}

func (s Store) psql(ctx context.Context, sql string) ([]byte, error) {
	return s.Compose.Exec(ctx, s.Service, nil, "psql", "-v", "ON_ERROR_STOP=1", "-U", s.User, "-d", s.Database, "-tAc", sql)
}

// Read returns the active driver row. present is false when the row or the
// table does not exist, which BloodHound treats as "use the configured driver".
func (s Store) Read(ctx context.Context) (string, bool, error) {
	driver, present, _, err := s.Lookup(ctx)
	return driver, present, err
}

// Lookup is Read that also says whether there is a database_switch table.
// BloodHound creates it whenever it starts, whatever its driver, so a database
// without one is one it has never started on.
func (s Store) Lookup(ctx context.Context) (driver string, present, table bool, err error) {
	out, err := s.psql(ctx, readSQL)
	if err != nil {
		if isMissingRelation(err, "database_switch") {
			return "", false, false, nil
		}
		return "", false, false, err
	}
	driver = strings.TrimSpace(string(out))
	return driver, driver != "", true, nil
}

// SchemaVersion is the newest migration BloodHound has applied to its
// database, as its migration tool records it (goose_db_version). It fails when
// there is no such record.
func (s Store) SchemaVersion(ctx context.Context) (int64, error) {
	out, err := s.psql(ctx, schemaVersionSQL)
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
}

// Set replaces the single row with the given driver name.
func (s Store) Set(ctx context.Context, driver string) error {
	if !driverNamePattern.MatchString(driver) {
		return fmt.Errorf("refusing to write driver name %q", driver)
	}
	_, err := s.psql(ctx, setSQL(driver))
	return err
}

// Delete removes the row so BloodHound falls back to bhe_graph_driver.
func (s Store) Delete(ctx context.Context) error {
	_, err := s.psql(ctx, "delete from database_switch")
	if isMissingRelation(err, "database_switch") {
		return nil
	}
	return err
}

// CountGraph returns node and edge counts from the PostgreSQL graph tables,
// zero if the tables are absent (graph still on Neo4j).
func (s Store) CountGraph(ctx context.Context) (int64, int64, error) {
	out, err := s.psql(ctx, countSQL)
	if err != nil {
		if isMissingRelation(err, "node", "edge") {
			return 0, 0, nil
		}
		return 0, 0, err
	}
	parts := strings.Split(strings.TrimSpace(string(out)), "|")
	if len(parts) != 2 {
		return 0, 0, fmt.Errorf("unexpected count output %q", out)
	}
	nodes, err1 := strconv.ParseInt(parts[0], 10, 64)
	edges, err2 := strconv.ParseInt(parts[1], 10, 64)
	if err1 != nil || err2 != nil {
		return 0, 0, fmt.Errorf("unexpected count output %q", out)
	}
	return nodes, edges, nil
}

// ClearGraph empties the PostgreSQL graph tables. BloodHound's migrator only
// inserts, so a second migration into a graph an earlier one already filled
// collides with the unique object id index; clearing first is the only way to
// replace the graph rather than layer on top of it. Absent tables mean there
// is no PostgreSQL graph yet, which is already the wanted state.
//
// The truncate ends BloodTrail's watermark lineage as it commits (clearSQL):
// neither it nor the migration that refills the tables bumps the watermark
// counter, so a snapshot file saved from the graph being replaced would
// otherwise still read as current to the next BloodTrail boot.
func (s Store) ClearGraph(ctx context.Context) error {
	_, err := s.psql(ctx, clearSQL)
	if isMissingRelation(err, "node", "edge") {
		return nil
	}
	return err
}

// watermarkSQL asks whether BloodTrail's watermark table is there, by the
// same name endLineageSQL resolves it by.
const watermarkSQL = "select to_regclass('bloodtrail_watermark') is not null"

// HasWatermark reports whether BloodTrail's watermark table is in the
// database: the engine creates it the first time it starts against it, and
// neither BloodHound nor the installer removes it (a truncate of the graph
// keeps it), so it says that a BloodTrail server has run against this
// database at some point -- unless the database was since restored from a
// dump taken before that.
func (s Store) HasWatermark(ctx context.Context) (bool, error) {
	out, err := s.psql(ctx, watermarkSQL)
	if err != nil {
		return false, err
	}
	switch strings.TrimSpace(string(out)) {
	case "t":
		return true, nil
	case "f":
		return false, nil
	}
	return false, fmt.Errorf("unexpected answer %q to whether bloodtrail_watermark exists", out)
}

// migrationTableDDL creates the table the installer keeps its migration
// marker in: one row while a migration into the PostgreSQL graph has started
// and not completed. It is the installer's own; neither BloodHound nor the
// engine reads it.
const migrationTableDDL = "create table if not exists bloodtrail_migration (id smallint primary key default 1 check (id = 1), started_at timestamptz not null default now())"

const (
	markMigrationSQL    = migrationTableDDL + "; insert into bloodtrail_migration (id) values (1) on conflict (id) do update set started_at = now()"
	migrationPendingSQL = "select count(*) from bloodtrail_migration"
	endMigrationSQL     = migrationTableDDL + "; delete from bloodtrail_migration"
)

// MarkMigrationStarted records, in PostgreSQL itself, that a migration into
// its graph has started: the install marks it before it clears the graph or
// starts BloodHound's migrator, and only SetEndingMigration, once every check
// of the migrated graph has passed, takes it away. A truncate of the graph
// (ClearGraph) leaves it, and so does rollback, so it outlives the manifest
// of the install that failed: a later `rollback --keep-postgres` must not
// keep a graph that a migration left half filled.
func (s Store) MarkMigrationStarted(ctx context.Context) error {
	_, err := s.psql(ctx, markMigrationSQL)
	return err
}

// MigrationPending reports whether MarkMigrationStarted's marker is there: a
// migration into the PostgreSQL graph started and never completed. No table
// means no installer that keeps the marker has migrated into this database.
func (s Store) MigrationPending(ctx context.Context) (bool, error) {
	out, err := s.psql(ctx, migrationPendingSQL)
	if err != nil {
		if isMissingRelation(err, "bloodtrail_migration") {
			return false, nil
		}
		return false, err
	}
	n, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	if err != nil {
		return false, fmt.Errorf("unexpected count of migration markers %q", out)
	}
	return n > 0, nil
}

// SetEndingMigration is Set for the install that migrated: it replaces the
// driver row and removes the migration marker in one psql -c string, which
// PostgreSQL runs as one transaction, so the row never names the BloodTrail
// driver while the marker still says the migration is unfinished.
func (s Store) SetEndingMigration(ctx context.Context, driver string) error {
	if !driverNamePattern.MatchString(driver) {
		return fmt.Errorf("refusing to write driver name %q", driver)
	}
	_, err := s.psql(ctx, setSQL(driver)+"; "+endMigrationSQL)
	return err
}

// EndWatermarkLineage ends BloodTrail's watermark lineage (endLineageSQL), so
// that no snapshot file saved so far can be adopted by a later BloodTrail
// boot. The installer calls it wherever the graph changes hands with a
// writer that does not bump the watermark counter -- the stock BloodHound
// image, BloodHound's migrator: once a rollback has the stock image running,
// and again right before an install starts BloodTrail.
func (s Store) EndWatermarkLineage(ctx context.Context) error {
	_, err := s.psql(ctx, endLineageSQL)
	return err
}
