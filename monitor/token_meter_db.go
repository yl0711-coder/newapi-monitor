package monitor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// Token metering rewrites each observation several times while it is checked,
// so it keeps its own SQLite file. SQLite has one writer per file: with the
// tables in the main store, every metering commit delayed configuration saves
// and sampler writes. The file is a separate member of the runtime backup
// set: audit and delivery records cannot be reconstructed from request logs.
const tokenMeterStoreFile = "token-meter.db"

const (
	tokenMeterLegacyCopyBatch   = 2000
	tokenMeterLegacyDeleteBatch = 5000
	tokenMeterLegacyPause       = 20 * time.Millisecond
	tokenMeterLegacyRetry       = time.Minute
)

// Phases of moving tables that older versions kept in the main store.
// "copying": rows are being copied and metering is paused.
// "copied": every table matched its source count; main-store tables can go.
// "dropped": the main store no longer holds metering tables.
const (
	tokenMeterPhaseCopying = "copying"
	tokenMeterPhaseCopied  = "copied"
	tokenMeterPhaseDropped = "dropped"
	tokenMeterPhaseArchive = "archive"
)

type TokenMeterStoreMigration struct {
	ID        int `gorm:"primaryKey;autoIncrement:false"`
	Phase     string
	UpdatedAt int64 `gorm:"autoUpdateTime:false"`
}

type TokenMeterLegacyCopy struct {
	Name       string `gorm:"column:table_name;primaryKey"`
	SourceRows int64
	CopiedRows int64
	Done       bool
}

// tokenMeterMainTx returns the handle for main-store rows, such as the alert
// log, used inside a metering transaction. With one store it is tx itself.
func (m *Monitor) tokenMeterMainTx(tx *gorm.DB) *gorm.DB {
	if m.tokenMeterDB == nil || m.tokenMeterDB == m.storeDB {
		return tx
	}
	return m.storeDB.WithContext(tx.Statement.Context)
}

// tokenMeterStore returns the handle that owns metering tables.
func (m *Monitor) tokenMeterStore() *gorm.DB {
	if m.tokenMeterDB != nil {
		return m.tokenMeterDB
	}
	return m.storeDB
}

func tokenMeterLegacyCopyTableName() string { return "token_meter_legacy_copies" }

func (TokenMeterLegacyCopy) TableName() string { return tokenMeterLegacyCopyTableName() }

func (TokenMeterStoreMigration) TableName() string { return "token_meter_store_migrations" }

// openTokenMeterStore prepares metering storage during startup. Memory and
// offline-snapshot stores keep the tables in the main store as before.
func (m *Monitor) openTokenMeterStore(ctx context.Context, main *gorm.DB) error {
	path := strings.TrimSpace(m.cfg.TokenMeterStorePath)
	if m.cfg.LocalSnapshotOnly || !storeUsesFile(m.cfg.StorePath) || path == "" {
		m.tokenMeterDB = nil
		return migrateTokenMeterMain(main)
	}
	if sameStorePath(path, m.cfg.StorePath) || sameStorePath(path, m.cfg.UsageFactsStorePath) || sameStorePath(path, m.cfg.NginxEvidenceStorePath) {
		return errors.New("Token 计量库必须与主库、用量事实库和入口证据库分开")
	}
	dsn := path + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=temp_store(2)"
	db, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		return fmt.Errorf("打开 Token 计量库失败: %w", err)
	}
	if err := m.prepareTokenMeterStore(db.WithContext(ctx), main, path); err != nil {
		if sqlDB, dbErr := db.DB(); dbErr == nil {
			_ = sqlDB.Close()
		}
		return err
	}
	m.tokenMeterDB = db
	return nil
}

func (m *Monitor) prepareTokenMeterStore(db, main *gorm.DB, path string) error {
	if err := db.AutoMigrate(&TokenMeterStoreMigration{}, &TokenMeterLegacyCopy{}); err != nil {
		return fmt.Errorf("Token 计量库迁移记录初始化失败: %w", err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		return fmt.Errorf("设置 Token 计量库权限失败: %w", err)
	}
	legacy, err := tokenMeterSchemaTables(main)
	if err != nil {
		return fmt.Errorf("读取主库 Token 计量表失败: %w", err)
	}
	var state TokenMeterStoreMigration
	if err := db.Where("id=1").Limit(1).Find(&state).Error; err != nil {
		return err
	}
	switch {
	case len(legacy) == 0:
		if state.Phase == tokenMeterPhaseCopying {
			return errors.New("主库 Token 计量表在复制完成前消失，拒绝将部分副本标记为完整")
		}
		return m.upgradeTokenMeterStore(db, tokenMeterPhaseDropped)
	case state.Phase == tokenMeterPhaseCopied || state.Phase == tokenMeterPhaseDropped || state.Phase == tokenMeterPhaseArchive:
		// After a restart there is no proof that another binary did not
		// write to remaining source tables, even after a successful copy.
		slog.Warn("重新发现主库旧计量表，将封存以供核对，独立库游标不变")
		return m.upgradeTokenMeterStore(db, tokenMeterPhaseArchive)
	default:
		if err := createTokenMeterCopyTargets(db, main, legacy); err != nil {
			return fmt.Errorf("准备 Token 计量表复制失败: %w", err)
		}
		m.tokenMeterMigrationTotal.Store(int64(len(legacy)))
		m.tokenMeterMigrating.Store(true)
		return nil
	}
}

func setTokenMeterStorePhase(db *gorm.DB, phase string) error {
	return db.Save(&TokenMeterStoreMigration{ID: 1, Phase: phase, UpdatedAt: time.Now().Unix()}).Error
}

type tokenMeterSchemaObject struct {
	Type    string
	Name    string
	TblName string
	SQL     string
}

// tokenMeterSchemaTables lists metering tables in a store, including the
// observation counter. Copying the counter (and later its triggers) avoids
// rebuilding it: the rebuild groups by whole assessment documents and, on a
// large store, needs memory proportional to all of them.
func tokenMeterSchemaTables(db *gorm.DB) ([]tokenMeterSchemaObject, error) {
	var rows []tokenMeterSchemaObject
	err := db.Raw(`SELECT type,name,tbl_name,COALESCE(sql,'') AS sql FROM sqlite_master
WHERE type='table' AND (name GLOB 'token_meter_*' OR name IN ('ac_token_clock','ac_token_publication')) AND name NOT IN (?,?) ORDER BY name`,
		tokenMeterLegacyCopyTableName(), TokenMeterStoreMigration{}.TableName()).Scan(&rows).Error
	return rows, err
}

// tokenMeterIfNotExists makes a stored CREATE TABLE/TRIGGER statement
// repeatable. sqlite_master keeps the text without IF NOT EXISTS.
func tokenMeterIfNotExists(ddl, kind string) (string, error) {
	ddl = strings.TrimSpace(ddl)
	prefix := "CREATE " + kind + " "
	if !strings.HasPrefix(strings.ToUpper(ddl), prefix) {
		return "", fmt.Errorf("unexpected %s definition", strings.ToLower(kind))
	}
	rest := strings.TrimSpace(ddl[len(prefix):])
	if strings.HasPrefix(strings.ToUpper(rest), "IF NOT EXISTS ") {
		return ddl, nil
	}
	return prefix + "IF NOT EXISTS " + rest, nil
}

// The target tables take the exact source definition, so row values copy
// column for column. Indexes and triggers are created after the copy.
func createTokenMeterCopyTargets(db, main *gorm.DB, tables []tokenMeterSchemaObject) error {
	return db.Transaction(func(tx *gorm.DB) error {
		for _, t := range tables {
			ddl, err := tokenMeterIfNotExists(t.SQL, "TABLE")
			if err != nil {
				return fmt.Errorf("%s: %w", t.Name, err)
			}
			if err := tx.Exec(ddl).Error; err != nil {
				return err
			}
			var n int64
			if err := main.Raw("SELECT count(*) FROM " + quoteTokenMeterIdent(t.Name)).Scan(&n).Error; err != nil {
				return err
			}
			copyRow := TokenMeterLegacyCopy{Name: t.Name, SourceRows: n}
			if err := tx.Where("table_name=?", t.Name).Attrs(copyRow).FirstOrCreate(&copyRow).Error; err != nil {
				return err
			}
		}
		return tx.Save(&TokenMeterStoreMigration{ID: 1, Phase: tokenMeterPhaseCopying, UpdatedAt: time.Now().Unix()}).Error
	})
}

func quoteTokenMeterIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// runTokenMeterStoreMigration copies legacy rows, then removes them from the
// main store. It retries until done; metering stays paused while copying.
func (m *Monitor) runTokenMeterStoreMigration(ctx context.Context) {
	inPlace := m.tokenMeterUpgrading.Load()
	for ctx.Err() == nil {
		run := m.copyTokenMeterLegacy
		if inPlace {
			run = m.runTokenMeterUpgrade
		}
		err := run(ctx)
		if err == nil {
			m.tokenMeterMigrationRetry.Store(false)
			m.tokenMeterMigrating.Store(false)
			m.tokenMeterUpgrading.Store(false)
			slog.Info("Token 计量库已就绪", "in_place", inPlace)
			break
		}
		if ctx.Err() != nil {
			return
		}
		m.tokenMeterMigrationRetry.Store(true)
		slog.Error("Token 计量记录迁移失败，稍后重试", "err", err)
		if !waitSourceLifecycle(ctx, tokenMeterLegacyRetry) {
			return
		}
	}
	if inPlace && !m.tokenMeterLegacyCleanupPending() {
		return
	}
	m.runTokenMeterLegacyCleanup(ctx)
}

func (m *Monitor) runTokenMeterLegacyCleanup(ctx context.Context) {
	for ctx.Err() == nil {
		err := m.dropTokenMeterLegacy(ctx)
		if err == nil {
			return
		}
		if ctx.Err() != nil {
			return
		}
		slog.Warn("主库旧 Token 计量表清理暂停，稍后重试", "err", err)
		if !waitSourceLifecycle(ctx, tokenMeterLegacyRetry) {
			return
		}
	}
}

func (m *Monitor) copyTokenMeterLegacy(ctx context.Context) error {
	started := time.Now()
	if err := m.tokenMeterCopyRoom(); err != nil {
		return err
	}
	err := m.tokenMeterDB.WithContext(ctx).Connection(func(pinned *gorm.DB) error {
		// Each statement starts clean but stays on the pinned connection,
		// where the main store is attached.
		conn := pinned.Session(&gorm.Session{NewDB: true})
		if err := conn.Exec("ATTACH DATABASE ? AS legacy", m.cfg.StorePath).Error; err != nil {
			return fmt.Errorf("attach main store: %w", err)
		}
		defer conn.WithContext(context.Background()).Exec("DETACH DATABASE legacy")
		var copies []TokenMeterLegacyCopy
		if err := conn.Order("table_name").Find(&copies).Error; err != nil {
			return err
		}
		m.tokenMeterMigrationDone.Store(0)
		for _, c := range copies {
			if err := m.copyTokenMeterLegacyTable(ctx, conn, c); err != nil {
				return fmt.Errorf("%s: %w", c.Name, err)
			}
			m.tokenMeterMigrationDone.Add(1)
		}
		return copyTokenMeterLegacyTriggers(conn)
	})
	if err != nil {
		return err
	}
	// Indexes are built once, after the bulk copy, in the metering file only.
	// The counter and its triggers were copied, so it is not rebuilt.
	if err := migrateTokenMeterMain(m.tokenMeterDB.WithContext(ctx)); err != nil {
		return fmt.Errorf("build metering indexes: %w", err)
	}
	if err := acInstallJournal(m.storeDB.WithContext(ctx), m.tokenMeterDB.WithContext(ctx), true); err != nil {
		return fmt.Errorf("migrate Token publication cursor: %w", err)
	}
	if err := setTokenMeterStorePhase(m.tokenMeterDB.WithContext(ctx), tokenMeterPhaseCopied); err != nil {
		return err
	}
	slog.Info("Token 计量记录复制完成", "seconds", int(time.Since(started).Seconds()))
	return nil
}

type tokenMeterCopyPlan struct {
	columns      string
	rowid        bool
	withoutRowID bool
}

// copyTokenMeterLegacyTriggers recreates the report triggers after the rows,
// so the bulk copy did not fire them and the copied counter stays exact.
func copyTokenMeterLegacyTriggers(conn *gorm.DB) error {
	var triggers []tokenMeterSchemaObject
	if err := conn.Raw("SELECT type,name,tbl_name,sql FROM legacy.sqlite_master WHERE type='trigger' AND tbl_name GLOB 'token_meter_*' AND sql IS NOT NULL ORDER BY name").Scan(&triggers).Error; err != nil {
		return err
	}
	return conn.Transaction(func(tx *gorm.DB) error {
		for _, t := range triggers {
			// The old publication trigger reads ac_rule in the same file.
			if t.Name == "ac_token_publish" || t.Name == "ac_token_prune" {
				continue
			}
			ddl, err := tokenMeterIfNotExists(t.SQL, "TRIGGER")
			if err != nil {
				return fmt.Errorf("%s: %w", t.Name, err)
			}
			if err := tx.Exec(ddl).Error; err != nil {
				return fmt.Errorf("%s: %w", t.Name, err)
			}
		}
		return nil
	})
}

func tokenMeterLegacyCopyPlan(conn *gorm.DB, table string) (tokenMeterCopyPlan, error) {
	type column struct {
		Name string
		Type string
		PK   int
	}
	var source, target []column
	if err := conn.Raw("SELECT name,type,pk FROM pragma_table_info(?, 'legacy')", table).Scan(&source).Error; err != nil {
		return tokenMeterCopyPlan{}, err
	}
	if err := conn.Raw("SELECT name,type,pk FROM pragma_table_info(?, 'main')", table).Scan(&target).Error; err != nil {
		return tokenMeterCopyPlan{}, err
	}
	present := map[string]bool{}
	for _, c := range source {
		present[c.Name] = true
	}
	var names []string
	keys, integerKey := 0, false
	for _, c := range target {
		if c.PK > 0 {
			keys++
			integerKey = strings.EqualFold(c.Type, "INTEGER")
		}
		if present[c.Name] {
			names = append(names, quoteTokenMeterIdent(c.Name))
		}
	}
	if len(names) == 0 {
		return tokenMeterCopyPlan{}, errors.New("no shared columns")
	}
	var withoutRowID int64
	if err := conn.Raw("SELECT count(*) FROM main.sqlite_master WHERE type='table' AND name=? AND upper(sql) LIKE '%WITHOUT ROWID%'", table).Scan(&withoutRowID).Error; err != nil {
		return tokenMeterCopyPlan{}, err
	}
	// Keep the original rowid unless it is already an INTEGER PRIMARY KEY
	// column. Then the highest copied rowid is also the resume cursor.
	return tokenMeterCopyPlan{columns: strings.Join(names, ","), rowid: withoutRowID == 0 && !(keys == 1 && integerKey), withoutRowID: withoutRowID > 0}, nil
}

func (m *Monitor) copyTokenMeterLegacyTable(ctx context.Context, conn *gorm.DB, c TokenMeterLegacyCopy) error {
	plan, err := tokenMeterLegacyCopyPlan(conn, c.Name)
	if err != nil {
		return err
	}
	name := quoteTokenMeterIdent(c.Name)
	if err := verifyMeterCopyPrefix(conn, name, plan); err != nil {
		return err
	}
	cols := plan.columns
	if plan.rowid {
		cols = "rowid," + cols
	}
	for !plan.withoutRowID {
		if err := m.tokenMeterDiskRoom(); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		var copied int64
		err := conn.Transaction(func(tx *gorm.DB) error {
			var last int64
			if err := tx.Raw("SELECT COALESCE(MAX(rowid),0) FROM main." + name).Scan(&last).Error; err != nil {
				return err
			}
			res := tx.Exec("INSERT INTO main."+name+"("+cols+") SELECT "+cols+" FROM legacy."+name+" WHERE rowid>? ORDER BY rowid LIMIT ?", last, tokenMeterLegacyCopyBatch)
			copied = res.RowsAffected
			return res.Error
		})
		if err != nil {
			return err
		}
		if copied < tokenMeterLegacyCopyBatch {
			break
		}
		if !waitSourceLifecycle(ctx, tokenMeterLegacyPause) {
			return ctx.Err()
		}
	}
	if plan.withoutRowID {
		// The observation counter: keyed rows, streamed in key order.
		if err := conn.Exec("INSERT OR IGNORE INTO main." + name + "(" + cols + ") SELECT " + cols + " FROM legacy." + name).Error; err != nil {
			return err
		}
	}
	var source, target int64
	if err := conn.Raw("SELECT count(*) FROM legacy." + name).Scan(&source).Error; err != nil {
		return err
	}
	if err := conn.Raw("SELECT count(*) FROM main." + name).Scan(&target).Error; err != nil {
		return err
	}
	if source != target {
		return fmt.Errorf("row count mismatch: main store %d, metering store %d", source, target)
	}
	return conn.Model(&TokenMeterLegacyCopy{}).Where("table_name=?", c.Name).
		Updates(map[string]any{"source_rows": source, "copied_rows": target, "done": true}).Error
}

// dropTokenMeterLegacy removes the old tables from the main store in short
// transactions: triggers and indexes first, then rows in rowid order, then
// the empty tables. Freed pages stay in the main file for reuse.
func (m *Monitor) dropTokenMeterLegacy(ctx context.Context) error {
	main := m.storeDB.WithContext(ctx)
	var state TokenMeterStoreMigration
	if err := m.tokenMeterDB.WithContext(ctx).Take(&state, "id=1").Error; err != nil {
		return err
	}
	if state.Phase == tokenMeterPhaseArchive {
		if err := archiveRollbackMeter(main); err != nil {
			return err
		}
		return setTokenMeterStorePhase(m.tokenMeterDB.WithContext(ctx), tokenMeterPhaseDropped)
	}
	if state.Phase != tokenMeterPhaseCopied {
		return fmt.Errorf("禁止清理未验证的计量表: %s", state.Phase)
	}
	var objects []tokenMeterSchemaObject
	if err := main.Raw(`SELECT type,name,tbl_name,'' AS sql FROM sqlite_master
WHERE type IN ('trigger','index') AND (tbl_name GLOB 'token_meter_*' OR tbl_name='ac_token_publication') AND sql IS NOT NULL ORDER BY type DESC,name`).Scan(&objects).Error; err != nil {
		return err
	}
	for _, o := range objects {
		stmt := "DROP INDEX IF EXISTS " + quoteTokenMeterIdent(o.Name)
		if o.Type == "trigger" {
			stmt = "DROP TRIGGER IF EXISTS " + quoteTokenMeterIdent(o.Name)
		}
		if err := retryUpstreamLocalStore(ctx, func() error { return main.Exec(stmt).Error }); err != nil {
			return err
		}
	}
	var tables []tokenMeterSchemaObject
	if err := main.Raw("SELECT type,name,tbl_name,COALESCE(sql,'') AS sql FROM sqlite_master WHERE type='table' AND (name GLOB 'token_meter_*' OR name IN ('ac_token_clock','ac_token_publication')) ORDER BY name").Scan(&tables).Error; err != nil {
		return err
	}
	for _, t := range tables {
		if err := emptyTokenMeterLegacyTable(ctx, main, t); err != nil {
			return err
		}
	}
	if err := setTokenMeterStorePhase(m.tokenMeterDB.WithContext(ctx), tokenMeterPhaseDropped); err != nil {
		return err
	}
	slog.Info("主库旧 Token 计量表已清理", "tables", len(tables))
	return nil
}

func emptyTokenMeterLegacyTable(ctx context.Context, main *gorm.DB, t tokenMeterSchemaObject) error {
	name := quoteTokenMeterIdent(t.Name)
	if !strings.Contains(strings.ToUpper(t.SQL), "WITHOUT ROWID") {
		for {
			var n int64
			err := retryUpstreamLocalStore(ctx, func() error {
				res := main.Exec("DELETE FROM "+name+" WHERE rowid IN (SELECT rowid FROM "+name+" ORDER BY rowid LIMIT ?)", tokenMeterLegacyDeleteBatch)
				n = res.RowsAffected
				return res.Error
			})
			if err != nil {
				return err
			}
			if n == 0 {
				break
			}
			if !waitSourceLifecycle(ctx, tokenMeterLegacyPause) {
				return ctx.Err()
			}
		}
	}
	return retryUpstreamLocalStore(ctx, func() error { return main.Exec("DROP TABLE IF EXISTS " + name).Error })
}

// tokenMeterLegacyCleanupPending reports main-store tables left after a
// completed copy, for example after a restart or a rollback and re-upgrade.
func (m *Monitor) tokenMeterLegacyCleanupPending() bool {
	if m.tokenMeterDB == nil || m.tokenMeterMigrating.Load() || m.storeDB == nil {
		return false
	}
	tables, err := tokenMeterSchemaTables(m.storeDB)
	if err != nil {
		return false
	}
	var count int64
	if err := m.storeDB.Raw("SELECT count(*) FROM sqlite_master WHERE type='table' AND name=?", tokenMeterCountTable).Scan(&count).Error; err != nil {
		return false
	}
	return len(tables) > 0 || count > 0
}
