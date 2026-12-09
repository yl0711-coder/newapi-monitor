package monitor

import (
	"context"
	"database/sql"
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
}

func loadHKImportConfig(getenv func(string) string, region string) (hkImportConfig, bool) {
	c := hkImportConfig{
		dbPath: strings.TrimSpace(getenv("MONITOR_HK_USAGE_DB")), bucket: strings.TrimSpace(getenv("MONITOR_HK_USAGE_S3_BUCKET")),
		region: region, interval: 5 * time.Minute,
	}
	if s, err := strconv.Atoi(strings.TrimSpace(getenv("MONITOR_HK_USAGE_IMPORT_SECONDS"))); err == nil && s >= 60 && s <= 3600 {
		c.interval = time.Duration(s) * time.Second
	}
	return c, c.dbPath != "" && c.bucket != "" && c.region != ""
}

// startHKUsageImport runs independently of the main-site source: a NewAPI
// outage neither stops nor is affected by the Hong Kong import.
func (m *Monitor) startHKUsageImport(ctx context.Context) {
	cfg, ok := loadHKImportConfig(os.Getenv, m.cfg.AWSRegion)
	if !ok {
		return
	}
	m.goSupervised(ctx, "hk_usage_import", func(ctx context.Context) { runHKUsageImport(ctx, cfg) })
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

func runHKUsageImport(ctx context.Context, cfg hkImportConfig) {
	db, store, err := openHKUsageWriter(ctx, cfg.dbPath)
	if err != nil {
		slog.Warn("香港站用量库无法打开，导入未启动", "err", err)
		return
	}
	defer db.Close()
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(cfg.region), awsconfig.WithRetryMaxAttempts(2))
	if err != nil {
		slog.Warn("香港站用量导入无法加载 AWS 配置", "err", err)
		return
	}
	reader, err := siteusage.NewArchiveReader(s3.NewFromConfig(awsCfg), cfg.bucket)
	if err != nil {
		slog.Warn("香港站用量导入配置无效", "err", err)
		return
	}
	hkImportLoop(ctx, cfg.interval, func(turn context.Context) error { return hkImportTurn(turn, reader, store) })
}

// hkImportLoop runs one turn immediately, then every interval; consecutive
// failures back off up to 30 minutes.
func hkImportLoop(ctx context.Context, interval time.Duration, turn func(context.Context) error) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	failures := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		turnCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		err := turn(turnCtx)
		cancel()
		if ctx.Err() != nil {
			return
		}
		if err == nil {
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
	if err != nil {
		slog.Warn("香港站用量导入未全部完成，失败批次下轮重试", append(attrs, "failed", rep.Failed, "unexpected", rep.Foreign, "err", err)...)
		return err
	}
	if rep.New > 0 {
		slog.Info("香港站用量导入完成", attrs...)
	}
	return nil
}
