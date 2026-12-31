package monitor

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

// hkImportConfig enables the Hong Kong import only when both the dedicated
// store and the receiver bucket are configured. Credentials come from the SDK
// default chain; the identity needs only the receiver's Monitor reader policy.
type hkImportConfig struct {
	dbPath, bucket, region string
	interval               time.Duration
	excluded               []hkExcluded
}

// hkExcluded is one internal record kept out of customer totals, configured
// as MONITOR_HK_USAGE_EXCLUDED="99:内部验收样单,123:…".
type hkExcluded struct {
	id     int64
	reason string
}

func parseHKExcluded(v string) ([]hkExcluded, bool) {
	var out []hkExcluded
	for _, part := range strings.Split(v, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		idText, reason, ok := strings.Cut(part, ":")
		id, err := strconv.ParseInt(strings.TrimSpace(idText), 10, 64)
		if !ok || err != nil || id <= 0 || strings.TrimSpace(reason) == "" {
			return nil, false
		}
		out = append(out, hkExcluded{id: id, reason: strings.TrimSpace(reason)})
	}
	return out, true
}

func loadHKImportConfig(getenv func(string) string, region string) (hkImportConfig, bool) {
	c := hkImportConfig{
		dbPath: strings.TrimSpace(getenv("MONITOR_HK_USAGE_DB")), bucket: strings.TrimSpace(getenv("MONITOR_HK_USAGE_S3_BUCKET")),
		region: region, interval: 5 * time.Minute,
	}
	if s, err := strconv.Atoi(strings.TrimSpace(getenv("MONITOR_HK_USAGE_IMPORT_SECONDS"))); err == nil && s >= 60 && s <= 3600 {
		c.interval = time.Duration(s) * time.Second
	}
	excluded, valid := parseHKExcluded(getenv("MONITOR_HK_USAGE_EXCLUDED"))
	if !valid {
		// Importing without a readable exclusion list could count internal
		// requests as customer usage; do not start.
		slog.Warn("MONITOR_HK_USAGE_EXCLUDED 格式无效，香港站用量导入未启动")
		return c, false
	}
	c.excluded = excluded
	return c, c.dbPath != "" && c.bucket != "" && c.region != ""
}

// startHKUsageImport runs independently of the main-site source: a NewAPI
// outage neither stops nor is affected by the Hong Kong import.
func (m *Monitor) startHKUsageImport(ctx context.Context) {
	cfg, ok := loadHKImportConfig(os.Getenv, m.cfg.AWSRegion)
	if !ok {
		return
	}
	m.hkImportNow = make(chan chan error)
	m.goSupervised(ctx, "hk_usage_import", func(ctx context.Context) { runHKUsageImport(ctx, cfg, m.hkImportNow) })
}

func openHKUsageWriter(ctx context.Context, path string) (*sql.DB, *siteusage.SQLiteStore, error) {
	dsn := url.URL{Scheme: "file", Path: path, RawQuery: "_pragma=busy_timeout(5000)"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, nil, err
	}
	db.SetMaxOpenConns(1)
	store, err := siteusage.OpenSQLite(ctx, db)
	if err != nil {
		_ = db.Close()
		return nil, nil, err
	}
	return db, store, nil
}

// runHKUsageImport opens the store and the S3 reader inside the loop, so a
// temporary failure at startup is retried instead of disabling the import
// until the next restart.
func runHKUsageImport(ctx context.Context, cfg hkImportConfig, now <-chan chan error) {
	var db *sql.DB
	var store *siteusage.SQLiteStore
	var reader *siteusage.ArchiveReader
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()
	hkImportLoop(ctx, cfg.interval, now, func(turn context.Context) error {
		var err error
		if store == nil {
			if db, store, err = openHKUsageWriter(turn, cfg.dbPath); err != nil {
				slog.Warn("香港站用量库无法打开，稍后重试", "err", err)
				return err
			}
		}
		if reader == nil {
			if reader, err = newHKArchiveReader(turn, cfg); err != nil {
				slog.Warn("香港站用量导入无法连接归档，稍后重试", "err", err)
				return err
			}
		}
		if err := applyHKExclusions(turn, store, cfg.excluded); err != nil {
			slog.Warn("香港站内部记录排除登记失败，本轮不导入", "err", err)
			return err
		}
		return hkImportTurn(turn, reader, store)
	})
}

func newHKArchiveReader(ctx context.Context, cfg hkImportConfig) (*siteusage.ArchiveReader, error) {
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(cfg.region), awsconfig.WithRetryMaxAttempts(2))
	if err != nil {
		return nil, err
	}
	return siteusage.NewArchiveReader(s3.NewFromConfig(awsCfg), cfg.bucket)
}

// hkImportLoop runs one turn immediately, then every interval; consecutive
// failures back off up to 30 minutes. A request on now runs a turn at once and
// receives its result.
func hkImportLoop(ctx context.Context, interval time.Duration, now <-chan chan error, turn func(context.Context) error) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	failures := 0
	for {
		var reply chan error
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		case reply = <-now:
		}
		turnCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		err := turn(turnCtx)
		cancel()
		if reply != nil {
			reply <- err // buffered by the caller
		}
		if ctx.Err() != nil {
			return
		}
		if err == nil || errors.Is(err, errHKNamesOnly) {
			failures = 0
		} else if failures < 3 {
			failures++
		}
		timer.Reset(min(interval<<failures, 30*time.Minute))
	}
}

func hkImportTurn(ctx context.Context, reader *siteusage.ArchiveReader, store *siteusage.SQLiteStore) error {
	started := time.Now()
	rep, err := siteusage.SyncFromArchive(ctx, reader, store)
	if recErr := store.RecordSync(context.WithoutCancel(ctx), siteusage.HongKongSite, started.Unix(), rep, err); recErr != nil {
		slog.Warn("香港站用量同步状态写入失败", "err", recErr)
	}
	attrs := []any{"listed", rep.Listed, "new_batches", rep.New, "imported", rep.Imported, "duplicate", rep.Duplicate,
		"smoke", rep.Smoke, "ms", time.Since(started).Milliseconds()}
	// The channel list is separate: its failure never holds back usage, and the
	// channel page shows how old the last list is.
	if _, chErr := siteusage.SyncChannels(ctx, reader, store); chErr != nil {
		slog.Warn("香港站渠道信息同步失败，下轮重试", "err", chErr)
	}
	_, nameErr := siteusage.SyncNames(ctx, reader, store)
	if nameErr != nil {
		slog.Warn("香港站用户名同步失败，下轮重试", "err", nameErr)
	}
	// Only reconciliation reads these two; the status page shows open hours.
	if _, hourErr := siteusage.SyncHours(ctx, reader, store); hourErr != nil {
		slog.Warn("香港站小时核对同步失败，下轮重试", "err", hourErr)
	}
	if periodErr := siteusage.SyncPeriods(ctx, reader, store); periodErr != nil {
		slog.Warn("香港站渠道地址和名称变更记录同步失败，下轮重试", "err", periodErr)
	}
	if accErr := siteusage.SyncAccounts(ctx, reader, store); accErr != nil {
		slog.Warn("香港站余额同步失败，下轮重试", "err", accErr)
	}
	if detErr := siteusage.SyncDetails(ctx, reader, store); detErr != nil {
		slog.Warn("香港站日志明细同步失败，下轮重试", "err", detErr)
	}
	if err != nil {
		slog.Warn("香港站用量导入未全部完成，失败批次下轮重试", append(attrs, "failed", rep.Failed, "unexpected", rep.Foreign, "err", err)...)
		return err
	}
	if rep.New > 0 {
		slog.Info("香港站用量导入完成", attrs...)
	}
	if nameErr != nil {
		return fmt.Errorf("%w: %w", errHKNamesOnly, nameErr)
	}
	return nil
}

// errHKNamesOnly means usage was imported but the names were not. A manual
// request reports it; it must not slow down the usage import.
var errHKNamesOnly = errors.New("hong kong names not imported")

// applyHKExclusions registers the configured records before each import, so
// an excluded record is never counted even for a moment. Registration is
// idempotent; removing an entry from the list does not re-include it.
func applyHKExclusions(ctx context.Context, store *siteusage.SQLiteStore, list []hkExcluded) error {
	for _, e := range list {
		changed, err := store.Exclude(ctx, siteusage.Key{Site: siteusage.HongKongSite, SourceLogID: e.id}, e.reason, time.Now().Unix())
		if err != nil {
			return err
		}
		if changed {
			slog.Info("香港站内部记录已排除出客户汇总", "source_log_id", e.id, "reason", e.reason)
		}
	}
	return nil
}
