package siteusage

import (
	"context"
	"database/sql"
	"errors"
)

const usageApplicationID = 0x53495553 // Dedicated file, not a Monitor or NewAPI DB.
const usageStoreSchema = 2

var (
	ErrStore       = errors.New("site usage requires its own SQLite store")
	ErrConflict    = errors.New("conflicting site usage record or batch")
	ErrMetricRange = errors.New("invalid or overflowing site usage metrics")
)

type SQLiteStore struct {
	db           *sql.DB
	hoursSettled bool // every hour was looked at once since the start
}

// OpenReader validates an existing dedicated store and never runs migrations.
// Open the caller-owned connection with mode=ro before invoking it.
func OpenReader(ctx context.Context, db *sql.DB) (*SQLiteStore, error) {
	if db == nil {
		return nil, ErrStore
	}
	var app, version int
	if err := db.QueryRowContext(ctx, "PRAGMA application_id").Scan(&app); err != nil {
		return nil, err
	}
	if err := db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return nil, err
	}
	if app != usageApplicationID || version != usageStoreSchema {
		return nil, ErrStore
	}
	return &SQLiteStore{db: db}, nil
}

const createUsageStore = `
CREATE TABLE site_usage_events (
    site_id TEXT NOT NULL,
    source_log_id INTEGER NOT NULL,
    fingerprint TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    user_id INTEGER NOT NULL,
    token_id INTEGER NOT NULL,
    channel_id INTEGER NOT NULL,
    channel_name TEXT,
    group_name TEXT NOT NULL,
    model TEXT NOT NULL,
    request_id TEXT NOT NULL,
    quota INTEGER NOT NULL,
    prompt_tokens INTEGER NOT NULL,
    completion_tokens INTEGER NOT NULL,
    cache_read_tokens INTEGER,
    cache_write_tokens INTEGER,
    PRIMARY KEY (site_id, source_log_id)
) STRICT, WITHOUT ROWID;
CREATE INDEX site_usage_events_site_created ON site_usage_events (site_id, created_at);
CREATE TABLE site_usage_imports (
    batch_id TEXT PRIMARY KEY,
    site_id TEXT NOT NULL,
    digest TEXT NOT NULL,
    imported INTEGER NOT NULL,
    duplicate INTEGER NOT NULL,
    smoke_excluded INTEGER NOT NULL
) STRICT, WITHOUT ROWID;
CREATE TABLE site_usage_minutes (
    site_id TEXT NOT NULL,
    minute_start INTEGER NOT NULL,
    consumption_count INTEGER NOT NULL,
    refund_count INTEGER NOT NULL,
    consume_quota INTEGER NOT NULL,
    refund_quota INTEGER NOT NULL,
    prompt_tokens INTEGER NOT NULL,
    completion_tokens INTEGER NOT NULL,
    cache_read_total INTEGER NOT NULL,
    cache_write_total INTEGER NOT NULL,
    cache_read_known INTEGER NOT NULL,
    cache_write_known INTEGER NOT NULL,
    PRIMARY KEY (site_id, minute_start)
) STRICT, WITHOUT ROWID;
CREATE TABLE site_usage_excluded (
    site_id TEXT NOT NULL,
    source_log_id INTEGER NOT NULL,
    reason TEXT NOT NULL CHECK (reason <> ''),
    added_at INTEGER NOT NULL,
    PRIMARY KEY (site_id, source_log_id)
) STRICT, WITHOUT ROWID;
CREATE TABLE site_usage_sync (
    site_id TEXT PRIMARY KEY,
    last_attempt_at INTEGER NOT NULL,
    last_success_at INTEGER NOT NULL,
    last_error TEXT NOT NULL,
    pending_failures INTEGER NOT NULL
) STRICT, WITHOUT ROWID;`

// OpenSQLite initializes only an empty or already-recognized dedicated store.
// The caller owns the connection, filesystem path, cache and busy-timeout.
func OpenSQLite(ctx context.Context, db *sql.DB) (*SQLiteStore, error) {
	if db == nil {
		return nil, ErrStore
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	if err := ensureUsageStore(ctx, tx); err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, createHourTables+createAccountTables+createDetailTables); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &SQLiteStore{db: db}, nil
}

func ensureUsageStore(ctx context.Context, tx *sql.Tx) error {
	var app, version int
	if err := tx.QueryRowContext(ctx, "PRAGMA application_id").Scan(&app); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	if app == usageApplicationID && version == usageStoreSchema {
		return nil
	}
	if app != 0 || version != 0 {
		return ErrStore
	}
	var hasObjects bool
	if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM sqlite_master)").Scan(&hasObjects); err != nil {
		return err
	}
	if hasObjects {
		return ErrStore
	}
	if _, err := tx.ExecContext(ctx, createUsageStore); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, "PRAGMA application_id=0x53495553; PRAGMA user_version=2;")
	return err
}

type ImportReceipt struct {
	BatchID, Digest, Site              string
	Imported, Duplicate, SmokeExcluded int
	Excluded                           int // imported but kept out of the totals
	Replay                             bool
}

// ImportArchive commits records, per-minute counters and the receipt together.
// No source watermark is inferred: a stored transport batch can be sparse.
func (s *SQLiteStore) ImportArchive(ctx context.Context, key, digest string, body []byte) (ImportReceipt, error) {
	if err := ctx.Err(); err != nil {
		return ImportReceipt{}, err
	}
	b, a, err := checkArchive(key, digest, body)
	if err != nil {
		return ImportReceipt{}, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ImportReceipt{}, err
	}
	defer func() { _ = tx.Rollback() }()
	rc, err := importUsageBatch(ctx, tx, b, a)
	if err != nil {
		return ImportReceipt{}, err
	}
	if err := tx.Commit(); err != nil {
		return ImportReceipt{}, err
	}
	return rc, nil
}

func importUsageBatch(ctx context.Context, tx *sql.Tx, b Batch, a archive) (ImportReceipt, error) {
	rc := ImportReceipt{BatchID: a.id, Site: b.Binding.Site, Digest: a.digest, SmokeExcluded: b.SmokeExcluded}
	old, err := existingImport(ctx, tx, rc)
	if err != nil || old.Replay {
		return old, err
	}
	minutes := map[int64]*MinuteCounters{}
	for _, r := range b.Records {
		inserted, err := insertUsageEvent(ctx, tx, r)
		if err != nil {
			return ImportReceipt{}, err
		}
		if !inserted {
			rc.Duplicate++
			continue
		}
		rc.Imported++
		excluded, err := isExcluded(ctx, tx, r.Key())
		if err != nil {
			return ImportReceipt{}, err
		}
		start := r.CreatedAt - r.CreatedAt%60
		if minutes[start] == nil {
			minutes[start] = new(MinuteCounters)
		}
		if excluded {
			// The minute is still marked as observed, with nothing counted;
			// the same state Exclude leaves after a later registration.
			rc.Excluded++
			continue
		}
		if !minutes[start].addRecord(r) {
			return ImportReceipt{}, ErrMetricRange
		}
	}
	for start, totals := range minutes {
		if err := writeMinute(ctx, tx, rc.Site, start, *totals); err != nil {
			return ImportReceipt{}, err
		}
		if err := reopenHour(ctx, tx, rc.Site, start); err != nil {
			return ImportReceipt{}, err
		}
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO site_usage_imports VALUES (?,?,?,?,?,?)", rc.BatchID, rc.Site,
		rc.Digest, rc.Imported, rc.Duplicate, rc.SmokeExcluded)
	return rc, err
}

func existingImport(ctx context.Context, tx *sql.Tx, want ImportReceipt) (ImportReceipt, error) {
	old := ImportReceipt{BatchID: want.BatchID}
	err := tx.QueryRowContext(ctx, `SELECT site_id, digest, imported, duplicate, smoke_excluded
FROM site_usage_imports WHERE batch_id=?`, want.BatchID).Scan(&old.Site, &old.Digest, &old.Imported, &old.Duplicate, &old.SmokeExcluded)
	if errors.Is(err, sql.ErrNoRows) {
		return ImportReceipt{}, nil
	}
	if err != nil {
		return ImportReceipt{}, err
	}
	if old.Site != want.Site || old.Digest != want.Digest {
		return ImportReceipt{}, ErrConflict
	}
	old.Replay = true
	return old, nil
}

func insertUsageEvent(ctx context.Context, tx *sql.Tx, r Record) (bool, error) {
	fingerprint, err := r.Fingerprint()
	if err != nil {
		return false, err
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO site_usage_events VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
ON CONFLICT (site_id, source_log_id) DO NOTHING`, r.Site, r.SourceLogID, fingerprint, r.CreatedAt,
		r.EventType, r.UserID, r.TokenID, r.ChannelID, r.ChannelName, r.Group, r.Model, r.RequestID,
		r.Quota, r.PromptTokens, r.CompletionTokens, r.CacheReadTokens, r.CacheWriteTokens)
	if err != nil {
		return false, err
	}
	changed, err := result.RowsAffected()
	if err != nil || changed != 0 {
		return changed == 1, err
	}
	var old string
	if err := tx.QueryRowContext(ctx, "SELECT fingerprint FROM site_usage_events WHERE site_id=? AND source_log_id=?",
		r.Site, r.SourceLogID).Scan(&old); err != nil {
		return false, err
	}
	if old != fingerprint {
		return false, ErrConflict
	}
	return false, nil
}
