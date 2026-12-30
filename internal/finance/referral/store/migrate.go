package store

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

//go:embed schema/001_foundation.sql
var foundationSQL string

//go:embed schema/002_recovery.sql
var recoverySQL string

//go:embed schema/003_identity.sql
var identitySQL string

//go:embed schema/004_accounts.sql
var accountsSQL string

//go:embed schema/005_staff_access.sql
var staffAccessSQL string

//go:embed schema/006_account_directory.sql
var accountDirectorySQL string

//go:embed schema/007_agency_setup.sql
var agencySetupSQL string

//go:embed schema/008_contract_timelines.sql
var contractTimelinesSQL string

//go:embed schema/009_organization_history.sql
var organizationHistorySQL string

//go:embed schema/010_recon_snapshots.sql
var reconSnapshotsSQL string

//go:embed schema/011_recon_staging.sql
var reconStagingSQL string

//go:embed schema/012_calculation_trials.sql
var calculationTrialsSQL string

//go:embed schema/013_publication.sql
var publicationSQL string

//go:embed schema/014_estimate_publication.sql
var estimatePublicationSQL string

//go:embed schema/015_daily_sources.sql
var dailySourcesSQL string

//go:embed schema/016_source_admission.sql
var sourceAdmissionSQL string

//go:embed schema/017_revenue_method.sql
var revenueMethodSQL string

//go:embed schema/018_management_config.sql
var managementConfigSQL string

//go:embed schema/019_automatic_earnings.sql
var automaticEarningsSQL string

//go:embed schema/020_original_password.sql
var originalPasswordSQL string

//go:embed schema/021_optional_rule.sql
var optionalRuleSQL string

func migrationScripts() []string {
	return []string{foundationSQL, recoverySQL, identitySQL, accountsSQL, staffAccessSQL, accountDirectorySQL, agencySetupSQL, contractTimelinesSQL, organizationHistorySQL, reconSnapshotsSQL, reconStagingSQL, calculationTrialsSQL, publicationSQL, estimatePublicationSQL, dailySourcesSQL, sourceAdmissionSQL, revenueMethodSQL, managementConfigSQL, automaticEarningsSQL, originalPasswordSQL, optionalRuleSQL}
}

// Initialize explicitly installs the foundation on a new, private database.
// Existing application-owned databases are verified; arbitrary SQLite files
// are never adopted. Later numbered migrations must have their own backups.
func Initialize(ctx context.Context, o Options) (Identity, error) {
	dir, e := checkOptions(o, true)
	if e != nil {
		return Identity{}, e
	}
	lock, e := lockWriter(filepath.Join(dir, "writer.lock"))
	if e != nil {
		return Identity{}, e
	}
	defer lock.Close()
	path := filepath.Join(dir, "referral.sqlite")
	f, e := privateFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR)
	if errors.Is(e, os.ErrExist) {
		f, e = privateFile(path, os.O_RDWR)
	}
	if e != nil {
		return Identity{}, e
	}
	f.Close()
	db, e := openDB(ctx, path, false)
	if e != nil {
		return Identity{}, e
	}
	defer db.Close()
	var count int
	if e = db.QueryRowContext(ctx, "SELECT count(*) FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'").Scan(&count); e != nil {
		return Identity{}, e
	}
	if count > 0 {
		// Inspect BEFORE changing WAL, metadata, or any existing object.
		return verify(ctx, db, o)
	}
	var existingVersion int
	if e = db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&existingVersion); e != nil {
		return Identity{}, e
	}
	if existingVersion != 0 {
		return Identity{}, ErrSchema
	}
	id := o.DatabaseID
	if id == "" {
		id, e = newID()
		if e != nil {
			return Identity{}, e
		}
	}
	var mode string
	if e = db.QueryRowContext(ctx, "PRAGMA journal_mode=WAL").Scan(&mode); e != nil {
		return Identity{}, e
	}
	if mode != "wal" {
		return Identity{}, ErrSchema
	}
	c, e := db.Conn(ctx)
	if e != nil {
		return Identity{}, e
	}
	defer c.Close()
	if _, e = c.ExecContext(ctx, "BEGIN IMMEDIATE"); e != nil {
		return Identity{}, e
	}
	defer rollbackConnection(c)
	for i, script := range migrationScripts() {
		if e = applyMigration(ctx, c, i+1, script, id, o.Environment); e != nil {
			return Identity{}, e
		}
	}
	if _, e = c.ExecContext(ctx, "COMMIT"); e != nil {
		return Identity{}, ErrCommitUnknown
	}
	return Identity{id, o.Environment, 1}, nil
}

func verify(ctx context.Context, db *sql.DB, o Options) (Identity, error) {
	id, version, e := inspectSchema(ctx, db, o)
	if e != nil {
		return Identity{}, e
	}
	if version != SchemaVersion {
		return Identity{}, ErrSchema
	}
	if _, e = ReadRecovery(ctx, db); e != nil {
		return Identity{}, ErrSchema
	}
	return id, nil
}
func inspectSchema(ctx context.Context, db *sql.DB, o Options) (Identity, int, error) {
	var id Identity
	var minReader, minWriter int
	e := db.QueryRowContext(ctx, "SELECT database_id,environment,recovery_epoch,min_reader,min_writer FROM ref_control WHERE singleton=1").Scan(&id.DatabaseID, &id.Environment, &id.RecoveryEpoch, &minReader, &minWriter)
	if e != nil || !validID(id.DatabaseID) || id.Environment != o.Environment || id.RecoveryEpoch < 1 || (o.DatabaseID != "" && o.DatabaseID != id.DatabaseID) {
		return Identity{}, 0, ErrIdentity
	}
	var version, count int
	if minReader > SchemaVersion || minWriter > SchemaVersion {
		return Identity{}, 0, ErrSchema
	}
	if e = db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); e != nil || version < 1 || version > SchemaVersion {
		return Identity{}, 0, ErrSchema
	}
	if e = db.QueryRowContext(ctx, "SELECT count(*) FROM ref_schema_migration").Scan(&count); e != nil || count != version {
		return Identity{}, 0, ErrSchema
	}
	for i, script := range migrationScripts()[:version] {
		var hash string
		if e = db.QueryRowContext(ctx, "SELECT digest FROM ref_schema_migration WHERE version=?", i+1).Scan(&hash); e != nil || hash != digest(script) {
			return Identity{}, 0, ErrSchema
		}
	}
	return id, version, nil
}

func applyMigration(ctx context.Context, c *sql.Conn, version int, script, id, environment string) error {
	if _, e := c.ExecContext(ctx, script); e != nil {
		return e
	}
	if version == 1 {
		if _, e := c.ExecContext(ctx, "INSERT INTO ref_control VALUES(1,?,?,1,1,1)", id, environment); e != nil {
			return e
		}
	}
	if version == 2 {
		incarnation, e := newID()
		if e != nil {
			return e
		}
		if _, e = c.ExecContext(ctx, "INSERT INTO ref_recovery VALUES(1,?,'active','',?)", incarnation, time.Now().Unix()); e != nil {
			return e
		}
	}
	if _, e := c.ExecContext(ctx, "INSERT INTO ref_schema_migration VALUES(?,?,?)", version, digest(script), time.Now().Unix()); e != nil {
		return e
	}
	_, e := c.ExecContext(ctx, "PRAGMA user_version="+strconv.Itoa(version))
	return e
}
