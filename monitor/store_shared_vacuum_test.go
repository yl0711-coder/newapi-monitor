package monitor

import (
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSharedVacuumPreservesOtherModulesAndRefusesOverwrite(t *testing.T) {
	if os.Getenv("MONITOR_TEST_SHARED_VACUUM") != "1" {
		t.Skip("explicit disposable filesystem with 8 GiB reserve required")
	}
	dir := t.TempDir()
	source := filepath.Join(dir, "monitor.db")
	facts := filepath.Join(dir, "usage-facts.db")
	db := createLegacyWALStore(t, source, legacyMainSchema, `INSERT INTO legacy_guard VALUES(1,'retain-other-module')`)
	for _, q := range []string{`CREATE TABLE token_metering_facts(log_id INTEGER PRIMARY KEY, operand TEXT)`, `INSERT INTO token_metering_facts VALUES(1,'9223372036854775807')`, `CREATE TABLE other_module(id INTEGER PRIMARY KEY,payload BLOB)`, `WITH RECURSIVE n(x) AS(VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<1000) INSERT INTO other_module SELECT x,zeroblob(8192) FROM n`, `DELETE FROM other_module WHERE id%2=0`, `PRAGMA wal_checkpoint(TRUNCATE)`} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	db.Close()
	recovery, err := PrepareCompressedMigrationSnapshot(t.Context(), source, facts, filepath.Join(dir, "recovery"), source, facts)
	if err != nil {
		t.Fatal(err)
	}
	_, hash, err := loadAndVerifyPreMigrationSnapshot(t.Context(), recovery)
	if err != nil {
		t.Fatal(err)
	}
	output := filepath.Join(dir, "compact.db")
	space, err := VacuumSharedStore(t.Context(), source, output, recovery, hash)
	if err != nil {
		t.Fatal(err)
	}
	if !space.Fits {
		t.Fatal("space preflight was skipped")
	}
	check, err := sql.Open("sqlite", sqliteReadOnlyDSN(output))
	if err != nil {
		t.Fatal(err)
	}
	defer check.Close()
	var value string
	var rows int
	if err := check.QueryRow("SELECT value FROM legacy_guard WHERE id=1").Scan(&value); err != nil || value != "retain-other-module" {
		t.Fatal("foreign module data changed", value, err)
	}
	if err := check.QueryRow("SELECT COUNT(*) FROM other_module").Scan(&rows); err != nil || rows != 500 {
		t.Fatal("shared rows lost", rows, err)
	}
	if err := check.QueryRow("SELECT operand FROM token_metering_facts WHERE log_id=1").Scan(&value); err != nil || value != "9223372036854775807" {
		t.Fatal("operand changed", err)
	}
	if _, err := VacuumSharedStore(t.Context(), source, output, recovery, hash); err == nil {
		t.Fatal("overwrote output")
	}
	if _, err := VacuumSharedStore(t.Context(), source, filepath.Join(dir, "unverified.db"), recovery, "invalid"); err == nil {
		t.Fatal("accepted unverified recovery")
	}
	// Preserve filename, schema, row counts and file size, but change an
	// existing value. Only the current content hash can reject this old backup.
	writer, err := sql.Open("sqlite", source)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{`UPDATE legacy_guard SET value='retain-newer-module' WHERE id=1`, `PRAGMA wal_checkpoint(TRUNCATE)`} {
		if _, err := writer.Exec(q); err != nil {
			writer.Close()
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	staleOutput := filepath.Join(dir, "stale.db")
	if _, err := VacuumSharedStore(t.Context(), source, staleOutput, recovery, hash); err == nil || !strings.Contains(err.Error(), "recovery is stale") {
		t.Fatal("accepted valid but stale recovery", err)
	}
	if _, err := os.Stat(staleOutput); !os.IsNotExist(err) {
		t.Fatal("stale recovery created an output", err)
	}
}
