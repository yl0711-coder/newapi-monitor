package monitor

// store_migration_backup.go protects both Monitor-owned SQLite files as one
// pre-migration recovery unit. It deliberately runs before either database is
// opened by GORM: an incomplete/corrupt snapshot must never be followed by an
// AutoMigrate.

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

const (
	preMigrationSnapshotVersion = 1
	// Bump this ID whenever either AutoMigrate model set or a post-migration
	// schema/data transform changes. Restarts of the same plan reuse its pinned
	// original snapshot, so they cannot prune away the old-image rollback point.
	// v68 adds Orion page/proof checkpoints and learned log-resource pacing.
	// Both families need a fresh pre-upgrade snapshot, never the v67 rollback point.
	// v69 adds the local finance gift-boundary hour/user range index. Pin a
	// fresh rollback snapshot before AutoMigrate, for both source-v2 layouts.
	// v67 combines main monthly statements with the local Token/Incident/FRT schema.
	// Neither parent plan can serve as this upgrade rollback point.
	// v65 adds bounded detection retry state and durable reference invalidation.
	// v64 adds local token detection heads, frozen revisions and references.
	// v63 combines main's upstream-token tables with the local Incident, Token
	// facts and FRT sum schemas. Neither parent's pinned snapshot is the rollback
	// point for this combined layout; advance both plans before AutoMigrate.
	// main's v59 adds upstream-token configuration, scan and work-state tables.
	// v60 adds the Incident ingest adapter tables (cursor, per-window state,
	// revision trail, gap summary, per-window impact contributions). They
	// change both the schema SHA and the table count, so the v59 snapshot is
	// no longer a valid rollback point for a v60 database: restoring it would
	// leave the new tables missing while the binary expects them. Both plan IDs
	// must move together — bumping only one makes the source-v2 database reuse
	// the wrong pinned snapshot.
	// local v59 adds the Incident core models.
	// v58 adds the evidence-store identity and recovery-gap columns to the
	// main CloudWatch cursor. Pin a new rollback point before AutoMigrate.
	// v57 adds exact TTFT projections to the independent stability-hour facts;
	// old stability rows remain visibly incomplete until the source is replayed.
	// v56 adds TTFT semantics versions and independent coverage watermarks so
	// historical request rows are not mistaken for fast requests.
	// v54 combines v1.18.3's v53 customer/CloudWatch models with v1.17.15's
	// v43 internal-account and business-group models. Both layouts need a new
	// rollback snapshot; neither parent's migration plan can be reused.
	// v85 combines the split metering store and billing schema from main v80 with local v84.
	// v84 replaces the four report count removal predicates. Do not reuse a v83 rollback point.
	// v83 fences overlapping observation updates and permits versioned local projections.
	// The two v76 branches share v75. Require a fresh proof even on a v79 database.
	preMigrationPlanID               = "main-facts-schema-20261231-v88-hk-tracked-users-from-20261229-v87-alert-review-from-20261228-v86-alert-zones-from-20261222-v85-split-meter-billing-union-v80-from-20261221-v84-report-count-lookup-from-20261218-v83-token-work-from-20261217-v82-monthly-card-probe-from-20261217-v81-seedance-network-from-20261216-v80-union-v76-stability-migration-resolution-from-20261216-v79-workbench-evidence-from-20261215-v78-alert-center-from-v77-seedance-from-20261215-v76-token-health-from-20261208-v75-merge-main-and-token-from-20261126-v69-finance-gift-boundary-range-from-v68-upstream-acquisition-orion-checkpoint-log-pace-from-v67-20261208-v74-token-report-counts-from-20261207-v73-token-repair-report-from-20261207-v72-customer-minute-replay-from-20261207-v71-customer-money-null-from-20261207-v70-customer-health-money-from-20261207-v69-token-meter-main-from-20261118-v68-token-result-projection-retention-from-20261109-v67-portal-monthly-statements-from-20261016-v66-token-delivery-v1-from-v65-token-detection-review-v2-from-v64-token-detection-v1-from-v63-upstream-token-attribution-from-v62-frt-sum-v1-from-v61-token-facts-v1-from-v60-incident-ingest-v1-from-v59-incident-core-v1-from-v58-nginx-evidence-store-proof-from-v57-stability-ttft-from-v56-ttft-coverage-from-v55-ttft-observed-over-3s-from-v54-customer-health-independent-members-v1-from-v52-upstream-errorlog-identity-archive-infra-resource-lifecycle-ecs-log-archive-rejection-user-id-pk-user-directory-customer-health-quota-cursor-responsibility-cloudwatch-investigation-audit-shadow-reconciliation-preroute-cursor-nginx-cursor-v1-nginx-repair-cursor-v1-nginx-evidence-backfill-v1-finance-user-credit-gift-facts-v1-finance-internal-accounts-business-groups-frt-sum-recompute-v2-lease-window-20261023-nginx-adaptive-evidence-20261028-customer-health-read-checkpoint-20261031-nginx-repair-read-width-20261101-nginx-independent-replay-v1"
	preMigrationCombinedPlanID       = "main-facts-schema-20261231-v88-hk-tracked-users-from-20261229-v87-alert-review-from-20261228-v86-alert-zones-from-20261222-v85-split-meter-billing-union-v80-from-20261221-v84-report-count-lookup-from-20261218-v83-token-work-from-20261217-v82-monthly-card-probe-from-20261217-v81-seedance-network-from-20261216-v80-union-v76-stability-migration-resolution-from-20261216-v79-workbench-evidence-from-20261215-v78-alert-center-from-v77-seedance-from-20261215-v76-token-health-from-20261208-v75-merge-main-and-token-from-20261126-v69-finance-gift-boundary-range-from-v68-upstream-acquisition-orion-checkpoint-log-pace-from-v67-20261208-v74-token-report-counts-from-20261207-v73-token-repair-report-from-20261207-v72-customer-minute-replay-from-20261207-v71-customer-money-null-from-20261207-v70-customer-health-money-from-20261207-v69-token-meter-main-from-20261118-v68-token-result-projection-retention-from-20261109-v67-portal-monthly-statements-from-20261016-v66-token-delivery-v1-from-v65-token-detection-review-v2-from-v64-token-detection-v1-from-v63-upstream-token-attribution-from-v62-frt-sum-v1-from-v61-token-facts-v1-from-v60-incident-ingest-v1-from-v59-incident-core-v1-from-v58-nginx-evidence-store-proof-from-v57-stability-ttft-from-v56-ttft-coverage-from-v55-ttft-observed-over-3s-from-v54-customer-health-independent-members-v1-from-v52-upstream-errorlog-identity-archive-infra-resource-lifecycle-ecs-log-archive-rejection-user-id-pk-user-directory-customer-health-quota-cursor-responsibility-cloudwatch-investigation-audit-shadow-reconciliation-preroute-cursor-nginx-cursor-v1-nginx-repair-cursor-v1-nginx-evidence-backfill-v1-nginx-source-v2-finance-user-credit-gift-facts-v1-finance-internal-accounts-business-groups-frt-sum-recompute-v2-lease-window-20261023-nginx-adaptive-evidence-20261028-customer-health-read-checkpoint-20261031-nginx-repair-read-width-20261101-nginx-independent-replay-v1"
	preMigrationSnapshotPrefix       = "pre-migrate-"
	preMigrationReferencePrefix      = ".pre-migration-plan-"
	preMigrationReferenceSuffix      = ".json"
	preMigrationManifestName         = "manifest.json"
	preMigrationReadyName            = "READY"
	preMigrationRestoreReadyName     = "PRE_MIGRATION_RESTORE_READY"
	preMigrationMainSnapshotName     = "monitor.db"
	preMigrationFactsSnapshotName    = "usage-facts.db"
	preMigrationSnapshotFileMaxBytes = 1 << 20
)

type sqliteQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

type sqliteLogicalInventory struct {
	SchemaSHA256 string           `json:"schema_sha256"`
	TableRows    map[string]int64 `json:"table_rows"`
}

type preMigrationSnapshotStore struct {
	Role          string           `json:"role"`
	SourceFile    string           `json:"source_file"`
	Present       bool             `json:"present"`
	SnapshotFile  string           `json:"snapshot_file,omitempty"`
	SizeBytes     int64            `json:"size_bytes,omitempty"`
	FileSHA256    string           `json:"file_sha256,omitempty"`
	Encoding      string           `json:"encoding,omitempty"`
	EncodedBytes  int64            `json:"encoded_bytes,omitempty"`
	EncodedSHA256 string           `json:"encoded_sha256,omitempty"`
	SchemaSHA256  string           `json:"schema_sha256,omitempty"`
	TableRows     map[string]int64 `json:"table_rows,omitempty"`
}

type preMigrationSnapshotManifest struct {
	FormatVersion int                         `json:"format_version"`
	MigrationPlan string                      `json:"migration_plan"`
	CreatedAt     string                      `json:"created_at"`
	Stores        []preMigrationSnapshotStore `json:"stores"`
	// "deferred": bytes were hashed in the outage window; quick_check and
	// row inventory of the copy run after start. Older readers ignore it.
	IntegrityVerification string `json:"integrity_verification,omitempty"`
}

type preMigrationPlanReference struct {
	FormatVersion  int    `json:"format_version"`
	MigrationPlan  string `json:"migration_plan"`
	SnapshotDir    string `json:"snapshot_dir"`
	ManifestSHA256 string `json:"manifest_sha256"`
}

type preMigrationSnapshotResult struct {
	SnapshotDir string
	Reused      bool
	checked     map[string]bool
	// Snapshot whose logical SQLite verification still has to run after start.
	pendingVerify string
}

func (r preMigrationSnapshotResult) checkedPath(path string) bool {
	return r.checked[normalizedStorePath(path)]
}

type preMigrationSource struct {
	role         string
	path         string
	sourceFile   string
	snapshotFile string
	present      bool
	db           *sql.DB
	conn         *sql.Conn
	inventory    sqliteLogicalInventory
	// Set only from a validated release window marker (see startup_release_window.go).
	integrityTrusted bool
}

func preMigrationSources(mainPath, factsPath string) []*preMigrationSource {
	sources := make([]*preMigrationSource, 0, 2)
	if storeUsesFile(mainPath) {
		sources = append(sources, &preMigrationSource{
			role: "main", path: mainPath, sourceFile: filepath.Base(mainPath), snapshotFile: preMigrationMainSnapshotName,
		})
	}
	if storeUsesFile(factsPath) && !sameStorePath(mainPath, factsPath) {
		sources = append(sources, &preMigrationSource{
			role: "facts", path: factsPath, sourceFile: filepath.Base(factsPath), snapshotFile: preMigrationFactsSnapshotName,
		})
	}
	return sources
}

func normalizedStorePath(path string) string {
	path = strings.TrimSpace(path)
	if path == "" {
		return ""
	}
	abs, err := filepath.Abs(filepath.Clean(path))
	if err != nil {
		return filepath.Clean(path)
	}
	return abs
}

func sameStorePath(a, b string) bool {
	a, b = normalizedStorePath(a), normalizedStorePath(b)
	if a == "" || b == "" {
		return false
	}
	if a == b {
		return true
	}
	aInfo, aErr := os.Stat(a)
	bInfo, bErr := os.Stat(b)
	return aErr == nil && bErr == nil && os.SameFile(aInfo, bInfo)
}

func sqliteReadWriteDSN(path string) string {
	// Keep this separate from the runtime WAL DSN. The migration gate must read
	// the journal mode already on disk rather than changing it before backup.
	dsn := sqliteReadOnlyDSN(path)
	return strings.Replace(dsn, "mode=ro", "mode=rw", 1)
}

type sqliteIntegrityQueryer interface {
	sqliteQueryer
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func sqliteQuickCheckQuery(ctx context.Context, q sqliteIntegrityQueryer) (err error) {
	// TEMP state must stay on one connection even when the live DB pool has
	// concurrent users. A transaction or an already pinned Conn is left owned
	// by its caller; only a Conn borrowed here is returned here.
	if db, ok := q.(*sql.DB); ok {
		conn, connErr := db.Conn(ctx)
		if connErr != nil {
			return connErr
		}
		defer func() {
			if closeErr := conn.Close(); err == nil {
				err = closeErr
			}
		}()
		q = conn
	}
	// The driver finalizes failed Exec statements, but its multi-statement
	// Query error path leaks an interrupted INSERT. close_v2 then succeeds
	// while the snapshot remains open, even after unlink. Execute materializing
	// work through ExecContext and reserve QueryContext for the small result.
	// The heavy scan still runs under a cancellable driver interrupt watcher.
	if _, err = q.ExecContext(ctx, `DROP TABLE IF EXISTS temp.monitor_integrity_result;
		CREATE TEMP TABLE monitor_integrity_result(quick_check TEXT);
		INSERT INTO temp.monitor_integrity_result SELECT quick_check FROM pragma_quick_check(100, 'main')`); err != nil {
		return err
	}
	rows, err := q.QueryContext(ctx, `SELECT quick_check FROM temp.monitor_integrity_result`)
	if err != nil {
		return err
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var result string
		if err := rows.Scan(&result); err != nil {
			return err
		}
		count++
		if strings.TrimSpace(strings.ToLower(result)) != "ok" {
			return fmt.Errorf("quick_check: %s", result)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if count != 1 {
		return fmt.Errorf("quick_check 返回 %d 行，期望 1 行 ok", count)
	}
	return nil
}

func quoteSQLiteIdentifier(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func writeInventorySchemaField(h hash.Hash, values ...string) {
	for _, value := range values {
		_, _ = io.WriteString(h, value)
		_, _ = h.Write([]byte{0})
	}
}

// inspectSQLiteLogicalInventory records every application table row count and
// a deterministic hash of all application schema objects. Counts are explicit
// (rather than inferred from file/page size) so VACUUM compaction cannot hide a
// missing table or row set.
func inspectSQLiteLogicalInventory(ctx context.Context, q sqliteQueryer) (sqliteLogicalInventory, error) {
	rows, err := q.QueryContext(ctx, `
SELECT type, name, tbl_name, COALESCE(sql, '')
FROM sqlite_master
WHERE name NOT LIKE 'sqlite_%'
ORDER BY type, name`)
	if err != nil {
		return sqliteLogicalInventory{}, err
	}
	type schemaObject struct {
		typ, name, table, sql string
	}
	objects := make([]schemaObject, 0)
	tableNames := make([]string, 0)
	for rows.Next() {
		var object schemaObject
		if err := rows.Scan(&object.typ, &object.name, &object.table, &object.sql); err != nil {
			_ = rows.Close()
			return sqliteLogicalInventory{}, err
		}
		objects = append(objects, object)
		if object.typ == "table" {
			tableNames = append(tableNames, object.name)
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return sqliteLogicalInventory{}, err
	}
	if err := rows.Close(); err != nil {
		return sqliteLogicalInventory{}, err
	}

	schemaHash := sha256.New()
	for _, object := range objects {
		writeInventorySchemaField(schemaHash, object.typ, object.name, object.table, object.sql)
	}
	tableRows := make(map[string]int64, len(tableNames))
	for _, table := range tableNames {
		var count int64
		query := "SELECT COUNT(*) FROM " + quoteSQLiteIdentifier(table)
		if err := runStoreStage(ctx, "table_inventory", table, func() error {
			return q.QueryRowContext(ctx, query).Scan(&count)
		}); err != nil {
			return sqliteLogicalInventory{}, fmt.Errorf("统计表 %q 行数失败: %w", table, err)
		}
		tableRows[table] = count
	}
	return sqliteLogicalInventory{
		SchemaSHA256: hex.EncodeToString(schemaHash.Sum(nil)),
		TableRows:    tableRows,
	}, nil
}

func compareSQLiteInventories(want, got sqliteLogicalInventory) error {
	if want.SchemaSHA256 != got.SchemaSHA256 {
		return fmt.Errorf("schema hash 不一致: source=%s snapshot=%s", want.SchemaSHA256, got.SchemaSHA256)
	}
	if len(want.TableRows) != len(got.TableRows) {
		return fmt.Errorf("表数量不一致: source=%d snapshot=%d", len(want.TableRows), len(got.TableRows))
	}
	names := make([]string, 0, len(want.TableRows))
	for name := range want.TableRows {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		gotCount, ok := got.TableRows[name]
		if !ok {
			return fmt.Errorf("快照缺少表 %q", name)
		}
		if want.TableRows[name] != gotCount {
			return fmt.Errorf("表 %q 行数不一致: source=%d snapshot=%d", name, want.TableRows[name], gotCount)
		}
	}
	return nil
}

func fileSHA256(path string) (string, int64, error) {
	return fileSHA256Context(context.Background(), path)
}

func fileSHA256Context(ctx context.Context, path string) (string, int64, error) {
	if err := ctx.Err(); err != nil {
		return "", 0, err
	}
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.CopyBuffer(h, snapshotDigestReader{ctx: ctx, Reader: f}, make([]byte, 512<<10))
	if err != nil {
		return "", 0, err
	}
	if err := ctx.Err(); err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

func syncFile(path string) error {
	// Use a writable descriptor for portability: some filesystems reject fsync
	// on an O_RDONLY descriptor even when the file itself is writable.
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	err = f.Sync()
	closeErr := f.Close()
	if err != nil {
		return err
	}
	return closeErr
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	err = dir.Sync()
	closeErr := dir.Close()
	if err != nil {
		return err
	}
	return closeErr
}

func existingRegularStore(path string) (bool, error) {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() {
		return false, fmt.Errorf("SQLite 路径不是普通文件: %s", path)
	}
	return true, nil
}

func lockPreMigrationSource(ctx context.Context, source *preMigrationSource, timer *startupTimer) error {
	present, err := existingRegularStore(source.path)
	if err != nil {
		return err
	}
	source.present = present
	if !present {
		return nil
	}
	db, err := sql.Open("sqlite", sqliteReadWriteDSN(source.path))
	if err != nil {
		return err
	}
	db.SetMaxOpenConns(1)
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return err
	}
	if err := timer.snapshotOperation(ctx, "source_wal_checkpoint", source.role, func() error {
		return checkpointSourceWAL(ctx, conn)
	}); err != nil {
		_ = conn.Close()
		_ = db.Close()
		return fmt.Errorf("迁移前合并 WAL 失败（请先停止旧 Monitor）: %w", err)
	}
	if err := timer.snapshotOperation(ctx, "source_write_gate", source.role, func() error {
		return sqliteExecStrict(ctx, conn, "BEGIN IMMEDIATE")
	}); err != nil {
		_ = conn.Close()
		_ = db.Close()
		return fmt.Errorf("获取迁移前写入闸门失败（请先停止旧 Monitor）: %w", err)
	}
	source.db = db
	source.conn = conn
	// The snapshot is a byte copy of the main file, so no WAL/journal frame may
	// exist while the gate is held.
	if err := requireEmptySidecars(source.path); err != nil {
		return fmt.Errorf("迁移前写入闸门校验失败: %w", err)
	}
	if source.integrityTrusted {
		timer.snapshotStep("source_integrity_release_preflight", time.Now(), nil)
	} else {
		warmStartupSQLite(ctx, source.path, timer, source.role)
		if err := timer.snapshotOperation(ctx, "source_integrity", source.role, func() error {
			return sqliteQuickCheckQuery(ctx, conn)
		}); err != nil {
			return fmt.Errorf("源库 quick_check 失败: %w", err)
		}
	}
	var inventory sqliteLogicalInventory
	if err := timer.snapshotOperation(ctx, "source_inventory", source.role, func() error {
		var err error
		inventory, err = inspectSQLiteLogicalInventory(ctx, conn)
		return err
	}); err != nil {
		return fmt.Errorf("源库计数清单失败: %w", err)
	}
	source.inventory = inventory
	releaseStartupSQLiteCache(ctx, source.path, timer, source.role)
	return nil
}

func releasePreMigrationSource(source *preMigrationSource) {
	if source.conn != nil {
		_, _ = source.conn.ExecContext(context.Background(), "ROLLBACK")
		_ = source.conn.Close()
		source.conn = nil
	}
	if source.db != nil {
		_ = source.db.Close()
		source.db = nil
	}
}

func releasePreMigrationSources(sources []*preMigrationSource) {
	for i := len(sources) - 1; i >= 0; i-- {
		releasePreMigrationSource(sources[i])
	}
}

func lockPreMigrationSources(ctx context.Context, sources []*preMigrationSource, timer *startupTimer) error {
	for _, source := range sources {
		if err := lockPreMigrationSource(ctx, source, timer); err != nil {
			releasePreMigrationSources(sources)
			return fmt.Errorf("%s SQLite 迁移前检查失败: %w", source.role, err)
		}
	}
	return nil
}

func verifySQLiteSnapshotFile(ctx context.Context, path string, want sqliteLogicalInventory) (string, int64, error) {
	return verifySQLiteSnapshotFileTimed(ctx, path, want, nil, "")
}

func verifySQLiteSnapshotFileTimed(ctx context.Context, path string, want sqliteLogicalInventory, timer *startupTimer, role string) (string, int64, error) {
	if _, err := checkSealedSnapshotSidecars(path); err != nil {
		return "", 0, err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return "", 0, err
	}
	if !info.Mode().IsRegular() {
		return "", 0, fmt.Errorf("快照不是普通文件: %s", filepath.Base(path))
	}
	// Verify the standalone file that RestorePreMigrationSnapshot copies.
	// A later WAL must not change the logical view while the main-file hash stays
	// the same.
	db, err := sql.Open("sqlite", sqliteReadOnlyDSN(path)+"&immutable=1")
	if err != nil {
		return "", 0, err
	}
	db.SetMaxOpenConns(1)
	if err := timer.snapshotOperation(ctx, "snapshot_integrity", role, func() error {
		return sqliteQuickCheckQuery(ctx, db)
	}); err != nil {
		_ = db.Close()
		return "", 0, fmt.Errorf("快照 quick_check 失败: %w", err)
	}
	var got sqliteLogicalInventory
	err = timer.snapshotOperation(ctx, "snapshot_inventory", role, func() error {
		var err error
		got, err = inspectSQLiteLogicalInventory(ctx, db)
		return err
	})
	closeErr := db.Close()
	if err != nil {
		return "", 0, fmt.Errorf("快照计数清单失败: %w", err)
	}
	if closeErr != nil {
		return "", 0, closeErr
	}
	if err := compareSQLiteInventories(want, got); err != nil {
		return "", 0, err
	}
	var hash string
	var size int64
	err = timer.snapshotOperation(ctx, "snapshot_digest", role, func() error {
		var err error
		hash, size, err = fileSHA256Context(ctx, path)
		return err
	})
	if err != nil {
		return "", 0, err
	}
	if _, err := checkSealedSnapshotSidecars(path); err != nil {
		return "", 0, err
	}
	return hash, size, nil
}

func validateSnapshotLeafName(name, field string) error {
	if name == "" || filepath.Base(name) != name || name == "." || name == ".." {
		return fmt.Errorf("%s 不是安全文件名", field)
	}
	return nil
}

func marshalAndSyncSnapshotManifest(dir string, manifest preMigrationSnapshotManifest) ([]byte, error) {
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return nil, err
	}
	data = append(data, '\n')
	manifestPath := filepath.Join(dir, preMigrationManifestName)
	if err := os.WriteFile(manifestPath, data, 0o600); err != nil {
		return nil, err
	}
	if err := syncFile(manifestPath); err != nil {
		return nil, err
	}
	digest := sha256.Sum256(data)
	readyData := []byte("sha256:" + hex.EncodeToString(digest[:]) + "\n")
	readyPath := filepath.Join(dir, preMigrationReadyName)
	if err := os.WriteFile(readyPath, readyData, 0o600); err != nil {
		return nil, err
	}
	if err := syncFile(readyPath); err != nil {
		return nil, err
	}
	return data, nil
}

func preMigrationReferenceName(mainPath, factsPath string) string {
	// The path key is stable across plan bumps. A new plan reads the prior
	// reference, publishes its own snapshot, then atomically replaces this one;
	// retention can subsequently retire the no-longer-pinned older plan.
	digest := sha256.Sum256([]byte("main-facts\x00" + normalizedStorePath(mainPath) + "\x00" + normalizedStorePath(factsPath)))
	return preMigrationReferencePrefix + hex.EncodeToString(digest[:16]) + preMigrationReferenceSuffix
}

func writePreMigrationPlanReference(dir, mainPath, factsPath, snapshotName, manifestHash, planID string) error {
	reference := preMigrationPlanReference{
		FormatVersion:  preMigrationSnapshotVersion,
		MigrationPlan:  planID,
		SnapshotDir:    snapshotName,
		ManifestSHA256: manifestHash,
	}
	data, err := json.MarshalIndent(reference, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	finalPath := filepath.Join(dir, preMigrationReferenceName(mainPath, factsPath))
	tmpPath := finalPath + fmt.Sprintf(".tmp-%d", time.Now().UnixNano())
	f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	_, writeErr := f.Write(data)
	syncErr := f.Sync()
	closeErr := f.Close()
	if writeErr != nil {
		return writeErr
	}
	if syncErr != nil {
		return syncErr
	}
	if closeErr != nil {
		return closeErr
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return err
	}
	cleanup = false
	return syncDirectory(dir)
}

func readPreMigrationPlanReference(dir, mainPath, factsPath string) (preMigrationPlanReference, bool, error) {
	path := filepath.Join(dir, preMigrationReferenceName(mainPath, factsPath))
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return preMigrationPlanReference{}, false, nil
	}
	if err != nil {
		return preMigrationPlanReference{}, false, err
	}
	if !info.Mode().IsRegular() {
		return preMigrationPlanReference{}, false, errors.New("迁移计划引用不是普通文件")
	}
	data, err := readSnapshotControlFile(path)
	if err != nil {
		return preMigrationPlanReference{}, false, err
	}
	var reference preMigrationPlanReference
	if err := json.Unmarshal(data, &reference); err != nil {
		return preMigrationPlanReference{}, false, fmt.Errorf("解析迁移计划引用失败: %w", err)
	}
	if reference.FormatVersion != preMigrationSnapshotVersion || reference.MigrationPlan == "" {
		return preMigrationPlanReference{}, false, errors.New("迁移计划引用版本/plan 无效")
	}
	if err := validateSnapshotLeafName(reference.SnapshotDir, "snapshot_dir"); err != nil {
		return preMigrationPlanReference{}, false, err
	}
	if len(reference.ManifestSHA256) != sha256.Size*2 {
		return preMigrationPlanReference{}, false, errors.New("迁移计划引用 manifest hash 无效")
	}
	return reference, true, nil
}

func reusePreMigrationPlanSnapshotWithWindow(ctx context.Context, dir, mainPath, factsPath, planID string, timer *startupTimer, window releaseWindowPlan) (preMigrationSnapshotResult, bool, error) {
	result := preMigrationSnapshotResult{checked: make(map[string]bool)}
	reference, found, err := readPreMigrationPlanReference(dir, mainPath, factsPath)
	if err != nil || !found {
		return result, found, err
	}
	if reference.MigrationPlan != planID {
		// A later schema plan supersedes the pointer only after its own snapshot is
		// durable. The prior plan is not an error and remains recoverable meanwhile.
		return result, false, nil
	}
	snapshotDir := filepath.Join(dir, reference.SnapshotDir)
	sources := preMigrationSources(mainPath, factsPath)
	var manifest preMigrationSnapshotManifest
	var offloaded bool
	err = timer.snapshotOperation(ctx, "pinned_snapshot_verification", "pair", func() error {
		var err error
		manifest, offloaded, err = loadStartupPinnedSnapshot(ctx, snapshotDir, reference.ManifestSHA256)
		return err
	})
	if err != nil {
		return result, true, fmt.Errorf("已固定的迁移前快照不可用: %w", err)
	}
	if manifest.MigrationPlan != planID {
		return result, true, errors.New("迁移计划引用与快照 manifest 不一致")
	}
	// A pinned snapshot whose deferred logical check never completed (for
	// example a restart within minutes of a release) is re-queued in the
	// background; the pinned digest above already proved its bytes.
	if !offloaded && manifest.IntegrityVerification == snapshotIntegrityDeferred &&
		!snapshotVerificationPassed(dir, reference.SnapshotDir) {
		result.pendingVerify = snapshotDir
	}
	manifestStores := make(map[string]preMigrationSnapshotStore, len(manifest.Stores))
	for _, store := range manifest.Stores {
		manifestStores[store.Role] = store
		if store.Present && !offloaded {
			releaseStartupSQLiteCache(ctx, filepath.Join(snapshotDir, store.SnapshotFile), timer, store.Role)
		}
	}
	if len(sources) != len(manifest.Stores) {
		return result, true, errors.New("迁移计划引用的数据库集合与当前配置不一致")
	}
	for i, source := range sources {
		store, ok := manifestStores[source.role]
		if !ok || store.SourceFile != source.sourceFile {
			return result, true, fmt.Errorf("迁移计划引用缺少当前 %s 数据库", source.role)
		}
		var checked bool
		var err error
		if window.integrityTrusted(source.path) {
			// The release controller proved this exact inode with quick_check
			// minutes ago; presence is still checked here.
			checked, err = existingRegularStore(source.path)
		} else {
			warmStartupSQLite(ctx, source.path, timer, source.role)
			err = timer.snapshotOperation(ctx, "live_"+source.role+"_integrity", source.role, func() error {
				var err error
				checkCtx, cancel := context.WithTimeout(ctx, storeStartupIntegrityBudget(source.path))
				defer cancel()
				checked, err = preflightStoreIntegrityContext(checkCtx, source.path)
				return err
			})
		}
		if err != nil {
			return result, true, fmt.Errorf("当前 %s SQLite 完整性检查失败: %w", source.role, err)
		}
		if store.Present && !checked {
			return result, true, fmt.Errorf("当前 %s SQLite 丢失；拒绝用空库越过已固定快照", source.role)
		}
		if checked {
			result.checked[normalizedStorePath(source.path)] = true
		}
		if i+1 < len(sources) {
			releaseStartupSQLiteCache(ctx, source.path, timer, source.role)
		}
	}
	result.SnapshotDir = snapshotDir
	result.Reused = true
	return result, true, nil
}

func reusePreMigrationPlanSnapshotWithMarkers(ctx context.Context, dir, mainPath, factsPath, planID string, markers map[string]bool) (preMigrationSnapshotResult, bool, error) {
	result := preMigrationSnapshotResult{checked: make(map[string]bool)}
	reference, found, err := readPreMigrationPlanReference(dir, mainPath, factsPath)
	if err != nil || !found {
		return result, found, err
	}
	if reference.MigrationPlan != planID {
		// A later schema plan supersedes the pointer only after its own snapshot is
		// durable. The prior plan is not an error and remains recoverable meanwhile.
		return result, false, nil
	}
	snapshotDir := filepath.Join(dir, reference.SnapshotDir)
	ctx = storeOperationContext(ctx, "restart")
	sources := preMigrationSources(mainPath, factsPath)
	if len(sources) == 0 {
		return result, true, errors.New("migration plan reference has no SQLite stores to verify")
	}
	useSnapshotControl := true
	for _, source := range sources {
		markerUsed := markers[normalizedStorePath(source.path)]
		checked := markerUsed
		var checkErr error
		if !markerUsed {
			checked, markerUsed, checkErr = preflightStartupStoreIntegrityMode(ctx, source.path)
		}
		if checkErr != nil {
			return result, true, fmt.Errorf("current %s SQLite integrity check failed: %w", source.role, checkErr)
		}
		if !markerUsed {
			useSnapshotControl = false
		}
		if checked {
			result.checked[normalizedStorePath(source.path)] = true
		}
	}
	var manifest preMigrationSnapshotManifest
	var manifestHash string
	if useSnapshotControl {
		err = runStoreStage(ctx, "pinned_snapshot_control", snapshotDir, func() error {
			var loadErr error
			manifest, manifestHash, loadErr = loadPinnedPreMigrationSnapshotControl(ctx, snapshotDir, reference.ManifestSHA256)
			return loadErr
		})
	} else {
		err = runStoreStage(ctx, "pinned_snapshot_validation", snapshotDir, func() error {
			var loadErr error
			manifest, manifestHash, loadErr = loadAndVerifyPinnedPreMigrationSnapshot(ctx, snapshotDir, reference.ManifestSHA256)
			return loadErr
		})
	}
	if err != nil {
		return result, true, fmt.Errorf("已固定的迁移前快照不可用: %w", err)
	}
	if manifest.MigrationPlan != planID || manifestHash != reference.ManifestSHA256 {
		return result, true, errors.New("迁移计划引用与快照 manifest 不一致")
	}
	manifestStores := make(map[string]preMigrationSnapshotStore, len(manifest.Stores))
	for _, store := range manifest.Stores {
		manifestStores[store.Role] = store
	}
	if len(sources) != len(manifest.Stores) {
		return result, true, errors.New("迁移计划引用的数据库集合与当前配置不一致")
	}
	for _, source := range sources {
		store, ok := manifestStores[source.role]
		if !ok || store.SourceFile != source.sourceFile {
			return result, true, fmt.Errorf("迁移计划引用缺少当前 %s 数据库", source.role)
		}
		checked := result.checkedPath(source.path)
		if store.Present && !checked {
			return result, true, fmt.Errorf("当前 %s SQLite 丢失；拒绝用空库越过已固定快照", source.role)
		}
		if checked {
			result.checked[normalizedStorePath(source.path)] = true
		}
	}
	result.SnapshotDir = snapshotDir
	result.Reused = true
	return result, true, nil
}

// createPreMigrationSnapshot creates one atomically-published manifest for the
// main and facts stores. Both BEGIN IMMEDIATE locks are acquired before either
// VACUUM INTO starts, so the pair cannot change while it is copied. This is not
// process mutual exclusion: deployment must stop and confirm the old Monitor is
// gone before starting the candidate, because an idle old process could resume
// writing after these locks are released.
func (m *Monitor) createPreMigrationSnapshot(parent context.Context, mainPath, factsPath string, now time.Time) (preMigrationSnapshotResult, error) {
	result := preMigrationSnapshotResult{checked: make(map[string]bool)}
	sources := preMigrationSources(mainPath, factsPath)
	if len(sources) == 0 {
		return result, nil
	}

	ctx, cancel := context.WithTimeout(parent, storeBackupTimeout)
	defer cancel()
	dir := m.storeBackupDir()
	planID, err := m.preMigrationPlanForStore(ctx, mainPath)
	if err != nil {
		return result, err
	}
	window, reused, found, err := m.applyReleaseWindowOrReuse(ctx, dir, mainPath, factsPath, planID, sources, now)
	if err != nil || found {
		return reused, err
	}
	// The sequential snapshot temporarily needs another full copy of both stores. Refuse
	// migration before taking SQLite locks when the shared filesystem cannot
	// hold source+WAL plus the established 20%/2GiB safety reserve.
	if sourceBytes, err := storeBackupSourceBytes(mainPath, factsPath); err != nil {
		return result, fmt.Errorf("迁移前备份空间预检失败: %w", err)
	} else if sourceBytes > 0 {
		if err := preflightStoreBackupSpace(dir, mainPath, factsPath); err != nil {
			return result, fmt.Errorf("迁移前备份空间不足: %w", err)
		}
	}
	if err := lockPreMigrationSources(ctx, sources, m.startupTimer); err != nil {
		return result, err
	}
	defer releasePreMigrationSources(sources)
	present := 0
	for _, source := range sources {
		if source.present {
			result.checked[normalizedStorePath(source.path)] = true
			present++
		}
	}
	if present == 0 {
		return result, nil
	}

	if err := os.MkdirAll(dir, 0o700); err != nil {
		return result, fmt.Errorf("创建迁移前备份目录失败: %w", err)
	}
	stamp := now.UTC().Format("20060102-150405.000000000")
	finalName := preMigrationSnapshotPrefix + stamp
	finalDir := filepath.Join(dir, finalName)
	tmpDir := filepath.Join(dir, "."+finalName+".tmp")
	if err := os.Mkdir(tmpDir, 0o700); err != nil {
		return result, fmt.Errorf("创建迁移前临时快照目录失败: %w", err)
	}
	published := false
	defer func() {
		if !published {
			_ = os.RemoveAll(tmpDir)
		}
	}()

	manifest := preMigrationSnapshotManifest{
		FormatVersion:         preMigrationSnapshotVersion,
		MigrationPlan:         planID,
		CreatedAt:             now.UTC().Format(time.RFC3339Nano),
		Stores:                make([]preMigrationSnapshotStore, 0, len(sources)),
		IntegrityVerification: snapshotIntegrityDeferred,
	}
	for _, source := range sources {
		store, err := m.preparePreMigrationMember(ctx, tmpDir, source)
		if err != nil {
			return result, err
		}
		manifest.Stores = append(manifest.Stores, store)
	}
	var manifestData []byte
	err = m.startupTimer.snapshotOperation(ctx, "snapshot_manifest_sync", "pair", func() error {
		var err error
		manifestData, err = marshalAndSyncSnapshotManifest(tmpDir, manifest)
		return err
	})
	if err != nil {
		return result, fmt.Errorf("写入迁移前 manifest 失败: %w", err)
	}
	manifestDigest := sha256.Sum256(manifestData)
	manifestHash := hex.EncodeToString(manifestDigest[:])
	if err := syncDirectory(tmpDir); err != nil {
		return result, fmt.Errorf("迁移前快照目录落盘失败: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	err = m.startupTimer.snapshotOperation(ctx, "snapshot_publish", "pair", func() error {
		if err := os.Rename(tmpDir, finalDir); err != nil {
			return fmt.Errorf("发布迁移前快照失败: %w", err)
		}
		published = true
		result.SnapshotDir = finalDir
		if err := syncDirectory(dir); err != nil {
			return fmt.Errorf("迁移前快照发布目录落盘失败: %w", err)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := writePreMigrationPlanReference(dir, mainPath, factsPath, finalName, manifestHash, planID); err != nil {
			return fmt.Errorf("固定迁移前回滚点失败: %w", err)
		}
		m.afterPreMigrationSnapshotPublished(dir, finalDir, window)
		if err := prunePreMigrationSnapshots(dir, m.storeMigrationBackupRetention()); err != nil {
			// Keep the durable new rollback point even if retention cleanup fails.
			return fmt.Errorf("迁移前快照已完成，但清理旧快照失败: %w", err)
		}
		return nil
	})
	return result, err
}

// reusePreMigrationSnapshotAtStartup is the startup-only migration gate. It
// consumes offline integrity proofs and reads the already-published migration
// reference, but it never creates a new snapshot. Creating a snapshot (and the
// associated VACUUM/copy of a large SQLite store) belongs to an explicit
// offline maintenance command. A persistent store without a fixed reference
// therefore fails closed before schema probing or AutoMigrate.
func (m *Monitor) reusePreMigrationSnapshotAtStartup(parent context.Context, mainPath, factsPath string) (preMigrationSnapshotResult, error) {
	result := preMigrationSnapshotResult{checked: make(map[string]bool)}
	sources := preMigrationSources(mainPath, factsPath)
	if len(sources) == 0 {
		return result, nil
	}

	ctx, cancel := context.WithTimeout(parent, storeBackupTimeout)
	defer cancel()
	dir := m.storeBackupDir()
	// Check for a published reference before consuming one-shot proofs. This
	// preserves the proof when an operator still needs to prepare the offline
	// recovery set.
	if anyPresent, err := anyExistingPreMigrationSource(sources); err != nil {
		return result, err
	} else if !anyPresent {
		return result, nil
	}
	if _, found, err := readPreMigrationPlanReference(dir, mainPath, factsPath); err != nil {
		return result, fmt.Errorf("读取已固定迁移前快照引用失败: %w", err)
	} else if !found {
		return result, errors.New("启动迁移门禁缺少固定迁移前快照；请先停止写入并运行离线 prepare-migration-recovery")
	}

	markers := make(map[string]bool, len(sources))
	for _, source := range sources {
		reused, err := consumeStartupIntegrityMarker(ctx, source.path)
		if err != nil {
			return result, err
		}
		markers[normalizedStorePath(source.path)] = reused
	}
	for _, source := range sources {
		present, err := existingRegularStore(source.path)
		if err != nil {
			return result, err
		}
		if present && !markers[normalizedStorePath(source.path)] {
			return result, fmt.Errorf("%s SQLite 缺少已验证候选库/优雅关停证明；启动阶段拒绝执行完整扫描", source.role)
		}
	}
	planID, err := m.preMigrationPlanForStore(ctx, mainPath)
	if err != nil {
		return result, err
	}
	reused, found, err := reusePreMigrationPlanSnapshotWithMarkers(ctx, dir, mainPath, factsPath, planID, markers)
	if err != nil {
		return result, fmt.Errorf("复核已固定迁移前快照失败: %w", err)
	}
	if !found || !reused.Reused {
		return result, errors.New("启动迁移门禁缺少当前 migration plan 的固定快照；请先离线重新发布候选恢复点")
	}
	return reused, nil
}

func anyExistingPreMigrationSource(sources []*preMigrationSource) (bool, error) {
	for _, source := range sources {
		present, err := existingRegularStore(source.path)
		if err != nil {
			return false, err
		}
		if present {
			return true, nil
		}
	}
	return false, nil
}

func (m *Monitor) preMigrationPlanForStore(ctx context.Context, mainPath string) (string, error) {
	return InspectPreMigrationPlan(ctx, mainPath, m.cfg.NginxSourceV2Enabled)
}

// InspectPreMigrationPlan 以只读方式判定候选镜像对现有主库将选择的
// 迁移方案。发布预检在停旧 Monitor 之前调用它，因此不允许创建、
// 迁移或改写 SQLite；source-v2 部分存在时也必须是完整 schema。
func InspectPreMigrationPlan(ctx context.Context, mainPath string, sourceV2Enabled bool) (string, error) {
	present, err := existingRegularStore(mainPath)
	if err != nil {
		return "", err
	}
	if !present {
		if sourceV2Enabled {
			return preMigrationCombinedPlanID, nil
		}
		return preMigrationPlanID, nil
	}
	db, err := sql.Open("sqlite", sqliteReadOnlyDSN(mainPath))
	if err != nil {
		return "", err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ready, err := inspectNginxSourceV2Schema(ctx, db)
	if err != nil {
		return "", err
	}
	if !ready {
		if sourceV2Enabled {
			return preMigrationCombinedPlanID, nil
		}
		return preMigrationPlanID, nil
	}
	return preMigrationCombinedPlanID, nil
}

// currentMigrationPlanID labels periodic backup sets with the schema family
// they actually contain. A store that already owns the complete isolated
// source-v2 ledger remains on the combined v28 plan even when the feature flag
// is later disabled, so operators cannot mistake that backup for a pre-v2
// rollback point.
func (m *Monitor) currentMigrationPlanID() string {
	if m.cfg.NginxSourceV2Enabled || m.nginxSourceV2SchemaReady.Load() {
		return preMigrationCombinedPlanID
	}
	return preMigrationPlanID
}

func (m *Monitor) storeMigrationBackupRetention() int {
	retention := m.cfg.StoreMigrationBackupRetention
	if retention <= 0 {
		retention = 3
	}
	if retention > 30 {
		retention = 30
	}
	return retention
}

func prunePreMigrationSnapshots(dir string, retention int) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	protected := make(map[string]bool)
	for _, entry := range entries {
		name := entry.Name()
		if !entry.Type().IsRegular() || !strings.HasPrefix(name, preMigrationReferencePrefix) || !strings.HasSuffix(name, preMigrationReferenceSuffix) {
			continue
		}
		data, err := readSnapshotControlFile(filepath.Join(dir, name))
		if err != nil {
			continue
		}
		var reference preMigrationPlanReference
		if json.Unmarshal(data, &reference) == nil && validateSnapshotLeafName(reference.SnapshotDir, "snapshot_dir") == nil {
			protected[reference.SnapshotDir] = true
		}
	}
	paths := make([]string, 0)
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), preMigrationSnapshotPrefix) {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		if info, err := os.Lstat(filepath.Join(path, preMigrationReadyName)); err == nil && info.Mode().IsRegular() {
			paths = append(paths, path)
		}
	}
	sort.Strings(paths)
	for len(paths) > retention {
		removeAt := -1
		for i, path := range paths {
			if !protected[filepath.Base(path)] {
				removeAt = i
				break
			}
		}
		if removeAt < 0 {
			break
		}
		if err := os.RemoveAll(paths[removeAt]); err != nil {
			return fmt.Errorf("清理旧迁移前快照 %s 失败: %w", filepath.Base(paths[removeAt]), err)
		}
		paths = append(paths[:removeAt], paths[removeAt+1:]...)
	}
	return pruneSnapshotLeftovers(dir, paths)
}

// pruneSnapshotLeftovers runs only while createPreMigrationSnapshot still holds
// both stores' write gates, so no live process can own an unpublished
// ".pre-migrate-*.tmp" directory: any that remain are crash leftovers.
// Verification records whose snapshot directory is gone are removed too.
func pruneSnapshotLeftovers(dir string, kept []string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	keep := make(map[string]bool, len(kept))
	for _, path := range kept {
		keep[filepath.Base(path)] = true
	}
	for _, entry := range entries {
		name := entry.Name()
		switch {
		case entry.IsDir() && strings.HasPrefix(name, "."+preMigrationSnapshotPrefix) && strings.HasSuffix(name, ".tmp"):
			if err := os.RemoveAll(filepath.Join(dir, name)); err != nil {
				return fmt.Errorf("清理中断遗留的迁移前临时快照 %s 失败: %w", name, err)
			}
			slog.Info("已清理中断遗留的迁移前临时快照", "dir", name)
		case entry.Type().IsRegular() && strings.HasPrefix(name, snapshotVerificationPrefix) && strings.HasSuffix(name, ".json"):
			snapshot := strings.TrimSuffix(strings.TrimPrefix(name, snapshotVerificationPrefix), ".json")
			if !keep[snapshot] {
				_ = os.Remove(filepath.Join(dir, name))
			}
		}
	}
	return nil
}

func readSnapshotControlFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, preMigrationSnapshotFileMaxBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > preMigrationSnapshotFileMaxBytes {
		return nil, fmt.Errorf("控制文件超过 %d 字节", preMigrationSnapshotFileMaxBytes)
	}
	return data, nil
}

func loadAndVerifyPreMigrationSnapshot(ctx context.Context, snapshotDir string) (preMigrationSnapshotManifest, string, error) {
	return verifyPreMigrationSnapshot(ctx, snapshotDir, "")
}

// loadPreMigrationSnapshot keeps the pinned-digest test and maintenance
// callers compatible with the detailed verifier below.
func loadPreMigrationSnapshot(ctx context.Context, snapshotDir, pinnedManifestHash string) (preMigrationSnapshotManifest, string, error) {
	return verifyPreMigrationSnapshot(ctx, snapshotDir, pinnedManifestHash)
}

// The pinned manifest was published only after full quick_check, logical
// inventory and byte verification. Matching its anchored manifest and every
// file byte proves that same recovery point on ordinary restarts. Creation and
// offline restore still perform the full logical validation.
func loadAndVerifyPinnedPreMigrationSnapshot(ctx context.Context, snapshotDir, manifestHash string) (preMigrationSnapshotManifest, string, error) {
	if len(manifestHash) != sha256.Size*2 {
		return preMigrationSnapshotManifest{}, "", errors.New("固定快照 manifest hash 无效")
	}
	return verifyPreMigrationSnapshot(ctx, snapshotDir, manifestHash)
}

// loadPinnedPreMigrationSnapshotControl validates the small, durable control
// plane (READY, manifest hash, schema/table inventory and file sizes) without
// rereading every byte of an immutable rollback file. A full quick_check and
// byte hash still run when a snapshot is created, restored, or when an
// ordinary restart has no clean-shutdown proof to anchor the current store.
func loadPinnedPreMigrationSnapshotControl(ctx context.Context, snapshotDir, manifestHash string) (preMigrationSnapshotManifest, string, error) {
	if len(manifestHash) != sha256.Size*2 {
		return preMigrationSnapshotManifest{}, "", errors.New("固定快照 manifest hash 无效")
	}
	return verifyPreMigrationSnapshotMode(ctx, snapshotDir, manifestHash, snapshotFilesSized)
}

func verifyPreMigrationSnapshot(ctx context.Context, snapshotDir, pinnedManifestHash string) (preMigrationSnapshotManifest, string, error) {
	return verifyPreMigrationSnapshotMode(ctx, snapshotDir, pinnedManifestHash, snapshotFilesVerified)
}

func verifyPreMigrationSnapshotMode(ctx context.Context, snapshotDir, pinnedManifestHash string, files snapshotFileCheck) (preMigrationSnapshotManifest, string, error) {
	if err := ctx.Err(); err != nil {
		return preMigrationSnapshotManifest{}, "", err
	}
	info, err := os.Lstat(snapshotDir)
	if err != nil {
		return preMigrationSnapshotManifest{}, "", err
	}
	if !info.IsDir() {
		return preMigrationSnapshotManifest{}, "", errors.New("迁移前快照路径不是目录")
	}
	manifestData, err := readSnapshotControlFile(filepath.Join(snapshotDir, preMigrationManifestName))
	if err != nil {
		return preMigrationSnapshotManifest{}, "", fmt.Errorf("读取 manifest 失败: %w", err)
	}
	readyData, err := readSnapshotControlFile(filepath.Join(snapshotDir, preMigrationReadyName))
	if err != nil {
		return preMigrationSnapshotManifest{}, "", fmt.Errorf("快照未原子发布（缺少 READY）: %w", err)
	}
	digest := sha256.Sum256(manifestData)
	manifestHash := hex.EncodeToString(digest[:])
	if strings.TrimSpace(string(readyData)) != "sha256:"+manifestHash {
		return preMigrationSnapshotManifest{}, "", errors.New("READY 与 manifest 校验和不一致")
	}
	if pinnedManifestHash != "" && pinnedManifestHash != manifestHash {
		return preMigrationSnapshotManifest{}, "", errors.New("迁移计划引用与快照 manifest 不一致")
	}
	var manifest preMigrationSnapshotManifest
	if err := json.Unmarshal(manifestData, &manifest); err != nil {
		return preMigrationSnapshotManifest{}, "", fmt.Errorf("解析 manifest 失败: %w", err)
	}
	if manifest.FormatVersion != preMigrationSnapshotVersion {
		return preMigrationSnapshotManifest{}, "", fmt.Errorf("不支持的快照格式版本 %d", manifest.FormatVersion)
	}
	if strings.TrimSpace(manifest.MigrationPlan) == "" {
		return preMigrationSnapshotManifest{}, "", errors.New("manifest 缺少 migration_plan")
	}
	if len(manifest.Stores) == 0 || len(manifest.Stores) > 2 {
		return preMigrationSnapshotManifest{}, "", fmt.Errorf("manifest stores 数量无效: %d", len(manifest.Stores))
	}
	roles := make(map[string]bool, len(manifest.Stores))
	present := 0
	for _, store := range manifest.Stores {
		if store.Role != "main" && store.Role != "facts" {
			return preMigrationSnapshotManifest{}, "", fmt.Errorf("未知 store role %q", store.Role)
		}
		if roles[store.Role] {
			return preMigrationSnapshotManifest{}, "", fmt.Errorf("重复 store role %q", store.Role)
		}
		roles[store.Role] = true
		if err := validateSnapshotLeafName(store.SourceFile, "source_file"); err != nil {
			return preMigrationSnapshotManifest{}, "", err
		}
		if !store.Present {
			if store.SnapshotFile != "" || store.SizeBytes != 0 || store.FileSHA256 != "" || store.SchemaSHA256 != "" || len(store.TableRows) != 0 {
				return preMigrationSnapshotManifest{}, "", fmt.Errorf("缺失的 %s store 带有快照数据", store.Role)
			}
			continue
		}
		present++
		if err := validateSnapshotLeafName(store.SnapshotFile, "snapshot_file"); err != nil {
			return preMigrationSnapshotManifest{}, "", err
		}
		if store.SizeBytes <= 0 || len(store.FileSHA256) != sha256.Size*2 || len(store.SchemaSHA256) != sha256.Size*2 || store.TableRows == nil {
			return preMigrationSnapshotManifest{}, "", fmt.Errorf("%s store manifest 校验字段不完整", store.Role)
		}
		if files == snapshotFilesOffloaded {
			continue
		}
		path := filepath.Join(snapshotDir, store.SnapshotFile)
		if store.Encoding != "" {
			if err := verifyCompressedMigrationSnapshot(ctx, path, store, files == snapshotFilesVerified, pinnedManifestHash != ""); err != nil {
				return preMigrationSnapshotManifest{}, "", err
			}
			continue
		}
		if files == snapshotFilesVerified {
			if err := verifyPreMigrationSnapshotMember(ctx, path, store, pinnedManifestHash != ""); err != nil {
				return preMigrationSnapshotManifest{}, "", fmt.Errorf("%s 快照验证失败: %w", store.Role, err)
			}
		} else {
			info, err := os.Lstat(path)
			if err != nil {
				return preMigrationSnapshotManifest{}, "", fmt.Errorf("%s 快照文件不可用: %w", store.Role, err)
			}
			if !info.Mode().IsRegular() || info.Size() != store.SizeBytes {
				return preMigrationSnapshotManifest{}, "", fmt.Errorf("%s 快照文件类型/大小与 manifest 不一致", store.Role)
			}
		}
	}
	if present == 0 {
		return preMigrationSnapshotManifest{}, "", errors.New("manifest 不包含任何现有 SQLite")
	}
	return manifest, manifestHash, nil
}

func verifyPinnedSQLiteSnapshotBytes(ctx context.Context, path string) (string, int64, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return "", 0, err
	}
	if !info.Mode().IsRegular() {
		return "", 0, fmt.Errorf("快照不是普通文件: %s", filepath.Base(path))
	}
	if err := verifyPinnedSnapshotSidecars(path); err != nil {
		return "", 0, err
	}
	digest, size, err := fileSHA256Context(ctx, path)
	if err != nil {
		return "", 0, err
	}
	after, err := os.Lstat(path)
	if err != nil {
		return "", 0, err
	}
	if !after.Mode().IsRegular() || !os.SameFile(info, after) || info.Size() != after.Size() || !info.ModTime().Equal(after.ModTime()) || size != after.Size() {
		return "", 0, errors.New("固定快照在字节校验期间变化")
	}
	if err := verifyPinnedSnapshotSidecars(path); err != nil {
		return "", 0, err
	}
	return digest, size, nil
}

func verifyPinnedSnapshotSidecars(path string) error {
	// VACUUM INTO publishes a self-contained file. A later journal/WAL must
	// never make matching main-file bytes conceal changed snapshot contents.
	for _, suffix := range []string{"-wal", "-journal"} {
		sidecar, err := os.Lstat(path + suffix)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if !sidecar.Mode().IsRegular() || sidecar.Size() != 0 {
			return fmt.Errorf("固定快照存在活动边文件: %s", filepath.Base(path+suffix))
		}
	}
	return nil
}

func verifyPreMigrationSnapshotMember(ctx context.Context, path string, store preMigrationSnapshotStore, pinned bool) error {
	if pinned {
		verified, err := verifyPinnedSQLiteDigest(ctx, path, store)
		if verified || err != nil {
			return err
		}
	}
	inventory := sqliteLogicalInventory{SchemaSHA256: store.SchemaSHA256, TableRows: store.TableRows}
	fileHash, size, err := verifySQLiteSnapshotFile(ctx, path, inventory)
	if err != nil {
		return err
	}
	if size != store.SizeBytes || fileHash != store.FileSHA256 {
		return errors.New("快照文件哈希/大小与 manifest 不一致")
	}
	return nil
}

// writePreMigrationRestoreReady creates (never overwrites) and fsyncs the
// restore-ready marker naming the manifest that was restored. Ownership is
// reported even if writing or syncing fails, so cleanup removes only its own marker.
func writePreMigrationRestoreReady(targetDir, manifestHash string) (bool, error) {
	readyPath := filepath.Join(targetDir, preMigrationRestoreReadyName)
	readyData := []byte("snapshot_manifest_sha256:" + manifestHash + "\n")
	readyFile, err := os.OpenFile(readyPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return false, err
	}
	_, writeErr := readyFile.Write(readyData)
	syncErr := readyFile.Sync()
	closeErr := readyFile.Close()
	return true, errors.Join(writeErr, syncErr, closeErr)
}

type preMigrationRestoreStore struct {
	store          preMigrationSnapshotStore
	tmp, final     string
	staged, linked bool
}

func (item *preMigrationRestoreStore) stageAndVerify(ctx context.Context, snapshotDir string, timer *startupTimer) error {
	store := item.store
	if err := runStoreStage(ctx, "restore_copy_hash_sync", item.final, func() (err error) {
		if err := ctx.Err(); err != nil {
			return err
		}
		dst, err := os.OpenFile(item.tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return err
		}
		item.staged = true
		defer func() { err = errors.Join(err, dst.Close()) }()
		if err := copyVerifiedRestoreMember(ctx, dst, filepath.Join(snapshotDir, store.SnapshotFile), store); err != nil {
			return err
		}
		return dst.Sync()
	}); err != nil {
		return fmt.Errorf("复制或校验 %s 快照失败: %w", store.Role, err)
	}
	inventory := sqliteLogicalInventory{SchemaSHA256: store.SchemaSHA256, TableRows: store.TableRows}
	if err := runStoreStage(ctx, "restore_target_verify", item.final, func() error {
		fileHash, size, err := verifySQLiteSnapshotFileTimed(ctx, item.tmp, inventory, timer, store.Role)
		if err != nil {
			return err
		}
		if fileHash != store.FileSHA256 || size != store.SizeBytes {
			return errors.New("恢复文件哈希/大小不一致")
		}
		return nil
	}); err != nil {
		return fmt.Errorf("恢复后 %s 校验失败: %w", store.Role, err)
	}
	return nil
}

// RestorePreMigrationSnapshot verifies and restores a set into an empty target.
// The source digest is checked in the copy pass; the staged files get full
// SQLite and byte verification. READY is written only after both files are durable.
func RestorePreMigrationSnapshot(parent context.Context, snapshotDir, targetDir string) error {
	parent = storeOperationContext(parent, "offline_restore")
	ctx, cancel := context.WithTimeout(parent, storeBackupTimeout)
	defer cancel()
	manifest, manifestHash, err := verifyPreMigrationSnapshotMode(ctx, snapshotDir, "", snapshotFilesSized)
	if err != nil {
		return err
	}

	stores := make([]preMigrationRestoreStore, 0, len(manifest.Stores))
	targetNames := map[string]bool{preMigrationRestoreReadyName: true}
	for _, store := range manifest.Stores {
		if !store.Present {
			continue
		}
		tmp := "." + store.SourceFile + ".restore-tmp"
		if targetNames[store.SourceFile] || targetNames[tmp] {
			return errors.New("store 恢复文件名冲突")
		}
		targetNames[store.SourceFile], targetNames[tmp] = true, true
		stores = append(stores, preMigrationRestoreStore{
			store: store, tmp: filepath.Join(targetDir, tmp), final: filepath.Join(targetDir, store.SourceFile),
		})
	}

	createdTarget := false
	info, err := os.Lstat(targetDir)
	if errors.Is(err, os.ErrNotExist) {
		if err := os.Mkdir(targetDir, 0o700); err != nil {
			return fmt.Errorf("创建恢复目录失败: %w", err)
		}
		createdTarget = true
	} else if err != nil {
		return err
	} else if info.Mode()&os.ModeSymlink != 0 {
		return errors.New("恢复目标不得是符号链接")
	} else if !info.IsDir() {
		return errors.New("恢复目标不是目录")
	}
	entries, err := os.ReadDir(targetDir)
	if err != nil {
		return err
	}
	if len(entries) != 0 {
		return errors.New("恢复目标必须是全新的空目录/空数据卷；拒绝覆盖现有文件")
	}

	cleanup, readyCreated := true, false
	defer func() {
		if !cleanup {
			return
		}
		if readyCreated {
			_ = os.Remove(filepath.Join(targetDir, preMigrationRestoreReadyName))
		}
		for _, item := range stores {
			if item.staged {
				_ = os.Remove(item.tmp)
			}
			if item.linked {
				_ = os.Remove(item.final)
			}
		}
		if createdTarget {
			_ = os.Remove(targetDir)
		}
	}()
	timer := newStartupTimer()
	for i := range stores {
		if err := stores[i].stageAndVerify(ctx, snapshotDir, timer); err != nil {
			return err
		}
	}
	if err := syncDirectory(targetDir); err != nil {
		return err
	}
	for i := range stores {
		if err := ctx.Err(); err != nil {
			return err
		}
		item := &stores[i]
		// A hard-link publication is same-filesystem and fails if the final name
		// appeared concurrently; unlike os.Rename on Unix it cannot overwrite.
		if err := os.Link(item.tmp, item.final); err != nil {
			return fmt.Errorf("发布恢复文件 %s 失败: %w", item.store.SourceFile, err)
		}
		item.linked = true
		if err := os.Remove(item.tmp); err != nil {
			return fmt.Errorf("清理恢复暂存文件 %s 失败: %w", filepath.Base(item.tmp), err)
		}
		item.staged = false
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if readyCreated, err = writePreMigrationRestoreReady(targetDir, manifestHash); err != nil {
		return err
	}
	if err := syncDirectory(targetDir); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	cleanup = false
	return nil
}
