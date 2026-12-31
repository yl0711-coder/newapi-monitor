package monitor

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// A small durable publication, independent from the low-frequency config sync.
// Hit/baseline history survives restart and is never advanced by a page read.
//
// GroupGovernanceRealtimeState is the publication row v1.18.66 and earlier
// read and write (plain JSON). It is kept unchanged as the rollback copy.
type GroupGovernanceRealtimeState struct {
	ID            uint `gorm:"primaryKey;autoIncrement:false"`
	Generation    int64
	Through       int64
	UpdatedAt     int64
	LastAttemptAt int64
	LastError     string `gorm:"size:512"`
	ReportJSON    string `gorm:"type:text"`
	ControlJSON   string `gorm:"type:text"`
}

// GroupGovernanceRealtimePublication is the current publication, written on
// every pass (every 30 s) as gzip-compressed JSON in its own table.
//
// Why a separate table: as plain JSON the publication reached about 15 MiB on
// production (2,162 group/model and group/channel histories). SQLite rewrites
// a whole row, including every overflow page of its unchanged columns, on any
// UPDATE, so the single plain row cost about 33 MB of disk writes per minute
// (WAL plus checkpoint), over 95% of the process's writes (measured from WAL
// frames, 2026-11-18). A compressed copy kept in the same row would still drag
// the plain columns along on every update (measured locally: no reduction).
// The same JSON gzips 21-34x (about 0.5 MiB).
//
// Rollback: the plain row is refreshed every ggLegacyCopyEvery, so an older
// binary resumes from state at most that old (like a restart after a short
// outage). LegacyGeneration is the plain row's generation as last written or
// seen by this binary; a different plain generation means an older binary
// published since, and its plain row is then the current publication.
type GroupGovernanceRealtimePublication struct {
	ID               uint `gorm:"primaryKey;autoIncrement:false"`
	Generation       int64
	Through          int64
	UpdatedAt        int64
	LastAttemptAt    int64
	LastError        string `gorm:"size:512"`
	ReportGz         []byte `gorm:"column:report_gz"`
	ControlGz        []byte `gorm:"column:control_gz"`
	LegacyGeneration int64  `gorm:"column:legacy_generation"`
	LegacyWrittenAt  int64  `gorm:"column:legacy_written_at"`
}

func (GroupGovernanceRealtimePublication) TableName() string {
	return "group_governance_realtime_publications"
}

var ggLegacyCopyEvery = 30 * time.Minute

const ggPublicationMaxBytes = 16 << 20

// ggCheckPublicationBound bounds each part on its own, exactly as
// ggUnpackPublication reads it (also in v1.18.76/77 binaries, so a rollback can
// read this row). The old combined check rejected every pass once
// report+control together passed 16 MiB although each part was still readable
// (2026-12-03).
func ggCheckPublicationBound(report, control []byte) error {
	if len(report) > ggPublicationMaxBytes || len(control) > ggPublicationMaxBytes {
		return fmt.Errorf("governance publication write: report %d bytes, control %d bytes; a part exceeds 16 MiB bound", len(report), len(control))
	}
	return nil
}

func ggPackPublication(raw []byte) ([]byte, error) {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(raw); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func ggUnpackPublication(packed []byte) ([]byte, error) {
	zr, err := gzip.NewReader(bytes.NewReader(packed))
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	raw, err := io.ReadAll(io.LimitReader(zr, ggPublicationMaxBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > ggPublicationMaxBytes {
		return nil, fmt.Errorf("governance publication read: part exceeds 16 MiB bound")
	}
	return raw, nil
}

// ggRealtimeView is the current publication, from whichever table holds it.
type ggRealtimeView struct {
	Found      bool
	FromLegacy bool // the plain row is current (no compressed publication yet, or an older binary wrote last)
	Generation int64
	Through    int64
	UpdatedAt  int64
	LastError  string
	Report     []byte
	Control    []byte
	pub        GroupGovernanceRealtimePublication
	legacy     GroupGovernanceRealtimeState // metadata only
}

// loadGGRealtimeView reads the current publication. The large plain columns
// are read only when the plain row is the current one.
func loadGGRealtimeView(db *gorm.DB) (ggRealtimeView, error) {
	var v ggRealtimeView
	if err := db.Where("id=?", 1).Limit(1).Find(&v.pub).Error; err != nil {
		return v, err
	}
	if err := db.Select("id", "generation", "through", "updated_at", "last_attempt_at", "last_error").
		Where("id=?", 1).Limit(1).Find(&v.legacy).Error; err != nil {
		return v, err
	}
	if v.pub.ID != 0 && (v.legacy.ID == 0 || v.legacy.Generation == v.pub.LegacyGeneration) {
		report, err := ggUnpackPublication(v.pub.ReportGz)
		if err != nil {
			return v, err
		}
		control, err := ggUnpackPublication(v.pub.ControlGz)
		if err != nil {
			return v, err
		}
		v.Found, v.Generation, v.Through, v.UpdatedAt, v.LastError = true, v.pub.Generation, v.pub.Through, v.pub.UpdatedAt, v.pub.LastError
		v.Report, v.Control = report, control
		return v, nil
	}
	if v.legacy.ID == 0 {
		return v, nil
	}
	var plain GroupGovernanceRealtimeState
	if err := db.Select("report_json", "control_json").Where("id=?", 1).Limit(1).Find(&plain).Error; err != nil {
		return v, err
	}
	v.Found, v.FromLegacy = true, true
	v.Generation = max(v.legacy.Generation, v.pub.Generation)
	v.Through, v.UpdatedAt, v.LastError = v.legacy.Through, v.legacy.UpdatedAt, v.legacy.LastError
	v.Report, v.Control = []byte(plain.ReportJSON), []byte(plain.ControlJSON)
	return v, nil
}

func (m *Monitor) runGroupGovernanceRealtime(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.shutdownSignal():
			return
		case <-timer.C:
			if ctx.Err() != nil {
				return
			}
			if err := m.rebuildGroupGovernanceErrorMinute(ctx, time.Now().Unix()); err != nil && ctx.Err() == nil {
				slog.Warn("分组治理错误规则分钟重建延期")
			}
			if err := m.syncGroupGovernanceRealtime(ctx, time.Now()); err != nil && ctx.Err() == nil {
				slog.Warn("分组治理近期指标延期", "err", err)
				// Preserve the last publication and its real data cutoff.
				cctx, cancel := context.WithTimeout(ctx, time.Second)
				m.recordGroupGovernanceRealtimeDeferral(cctx, time.Now(), err)
				cancel()
			}
			if ctx.Err() == nil {
				cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
				if err := m.pruneGroupGovernanceErrorMinutes(cctx, time.Now()); err != nil && ctx.Err() == nil {
					slog.Warn("分组治理错误分钟保留清理失败", "err", err)
				}
				cancel()
			}
			timer.Reset(time.Duration(groupGovernancePolicy().PollSeconds) * time.Second)
		}
	}
}

func ggConfigurationKey(groups []GroupGovernanceGroup) string {
	// Snapshot revision/time changes are not configuration changes. Only the
	// membership used for operation scope resets continuity and normal history.
	type item struct {
		Group   string
		Current bool
	}
	values := make([]item, 0, len(groups))
	for _, g := range groups {
		values = append(values, item{g.Grp, g.Current})
	}
	b, _ := json.Marshal(values)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func (m *Monitor) syncGroupGovernanceRealtime(parent context.Context, now time.Time) error {
	if !m.cfg.GroupGovernanceEnabled || m.storeDB == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(parent, groupGovernanceReadBudget)
	defer cancel()
	var report ggRealtimeReport
	var prior ggRealtimeView
	var snapshot GroupGovernanceState
	var groups []GroupGovernanceGroup
	err := m.storeDB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var err error
		if prior, err = loadGGRealtimeView(tx); err != nil {
			return err
		}
		if err := tx.Where("id=?", 1).Limit(1).Find(&snapshot).Error; err != nil {
			return err
		}
		if err := tx.Select("grp,current").Order("grp").Limit(groupGovernanceMaxGroups + 1).Find(&groups).Error; err != nil {
			return err
		}
		local := &Monitor{cfg: m.cfg, storeDB: tx}
		report, err = local.readGroupGovernanceMetrics(withReportProjectionCache(ctx), now)
		return err
	})
	if err != nil {
		return ggReadBudgetError(parent, ctx, err)
	}
	// The transactional reader has no runtime atomics. Carry the actual source
	// failure separately; a historical finalizer failure is not a live-tail failure.
	failed := m.sourceLastFailureAt.Load() > m.sourceLastSuccessAt.Load()
	if m.cfg.CustomerHealthSourceEnabled {
		failed = failed || m.customerHealthSourceLastFailure.Load() > m.customerHealthSourceLastSuccess.Load()
	}
	if failed {
		report.Status, report.Note = "stale", "最近来源读取失败；保留已提交指标与真实截止时间，暂不能确认调整"
		for i := range report.Metrics {
			report.Metrics[i].Stale = true
			report.Metrics[i].Status = "stale"
		}
	}
	if len(groups) > groupGovernanceMaxGroups {
		return fmt.Errorf("group configuration exceeds bound")
	}
	if err = ggValidateMetricLimit(report.Metrics); err != nil {
		return err
	}
	p := groupGovernancePolicy()
	m.applyGroupGovernanceConfig(&report, snapshot, now)
	var control ggControl
	_ = json.Unmarshal(prior.Control, &control)
	ggRecommend(&report, &control, ggConfigurationKey(groups), p)
	report.AdviceReady = report.Status == "ready" && report.ConfigReady && report.RequestsComplete
	b, err := json.Marshal(report)
	if err != nil {
		return err
	}
	c, err := json.Marshal(control)
	if err != nil {
		return err
	}
	if err := ggCheckPublicationBound(b, c); err != nil {
		return err
	}
	reportGz, err := ggPackPublication(b)
	if err != nil {
		return err
	}
	controlGz, err := ggPackPublication(c)
	if err != nil {
		return err
	}
	nowUnix := now.Unix()
	generation := prior.Generation + 1
	pub := GroupGovernanceRealtimePublication{ID: 1, Generation: generation, Through: report.Through, UpdatedAt: nowUnix, LastAttemptAt: nowUnix,
		ReportGz: reportGz, ControlGz: controlGz, LegacyGeneration: prior.legacy.Generation, LegacyWrittenAt: prior.pub.LegacyWrittenAt}
	if prior.FromLegacy && prior.legacy.ID != 0 {
		// An older binary wrote the plain row last; it is the copy we now hold.
		pub.LegacyWrittenAt = prior.legacy.UpdatedAt
	}
	plainDue := prior.legacy.ID == 0 || nowUnix-pub.LegacyWrittenAt >= int64(ggLegacyCopyEvery/time.Second) || pub.LegacyWrittenAt > nowUnix
	legacy := GroupGovernanceRealtimeState{ID: 1, Generation: generation, Through: report.Through, UpdatedAt: nowUnix, LastAttemptAt: nowUnix, ReportJSON: string(b), ControlJSON: string(c)}
	if plainDue {
		pub.LegacyGeneration, pub.LegacyWrittenAt = generation, nowUnix
	}
	// The expensive reads and rule evaluation finish before the short writer
	// transaction. CAS on both rows prevents two instances (or an older binary
	// during a rollout) from consuming a pass twice.
	return ggReadBudgetError(parent, ctx, m.runLocalWrite(ctx, localWriteNormal, func(tx *gorm.DB) error {
		if prior.pub.ID == 0 {
			res := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&pub)
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected != 1 {
				return fmt.Errorf("governance publication superseded")
			}
		} else {
			res := tx.Model(&GroupGovernanceRealtimePublication{}).Where("id=1 AND generation=?", prior.pub.Generation).
				Select("generation", "through", "updated_at", "last_attempt_at", "last_error", "report_gz", "control_gz", "legacy_generation", "legacy_written_at").Updates(&pub)
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected != 1 {
				return fmt.Errorf("governance publication superseded")
			}
		}
		if plainDue {
			if prior.legacy.ID == 0 {
				res := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&legacy)
				if res.Error != nil {
					return res.Error
				}
				if res.RowsAffected != 1 {
					return fmt.Errorf("governance publication superseded")
				}
			} else {
				res := tx.Model(&GroupGovernanceRealtimeState{}).Where("id=1 AND generation=?", prior.legacy.Generation).
					Select("generation", "through", "updated_at", "last_attempt_at", "last_error", "report_json", "control_json").Updates(&legacy)
				if res.Error != nil {
					return res.Error
				}
				if res.RowsAffected != 1 {
					return fmt.Errorf("governance publication superseded")
				}
			}
		}
		return nil
	}))
}

// ggErrorMinuteRetentionBatch bounds one retention pass. At the 30-second
// poll it removes up to 120k rows an hour, well above the current ~8k rows an
// hour, so a backlog left by failed passes drains instead of growing.
const ggErrorMinuteRetentionBatch = 1000

// pruneGroupGovernanceErrorMinutes runs on every pass, independent of whether
// the publication succeeded. It used to run only inside a successful
// publication, so a failing publication stopped retention entirely.
// This derived error cache is independent of retained request facts; the
// bounded deletion never touches unfinished Token or source cursors.
func (m *Monitor) pruneGroupGovernanceErrorMinutes(ctx context.Context, now time.Time) error {
	if !m.cfg.GroupGovernanceEnabled || m.storeDB == nil {
		return nil
	}
	return m.runLocalWrite(ctx, localWriteBackground, func(tx *gorm.DB) error {
		return tx.Exec("DELETE FROM group_governance_error_minutes WHERE rowid IN (SELECT rowid FROM group_governance_error_minutes WHERE bucket_ts < ? ORDER BY bucket_ts LIMIT ?)",
			now.Unix()-86400, ggErrorMinuteRetentionBatch).Error
	})
}

// recordGroupGovernanceRealtimeDeferral marks the current publication as not
// refreshed. It updates the small compressed row when there is one; touching
// the large plain row would rewrite all of it.
func (m *Monitor) recordGroupGovernanceRealtimeDeferral(ctx context.Context, now time.Time, cause error) {
	message := "本轮本地计算未完成；保留上次结果，等待有界重试"
	if cause != nil {
		// Keep the real cause visible: a cap that fails every pass is not a
		// transient delay. Bounded so a long driver error cannot bloat the row.
		detail := []rune(cause.Error())
		if len(detail) > 300 {
			detail = append(detail[:300], '…')
		}
		message += "（原因：" + string(detail) + "）"
	}
	updates := map[string]any{"last_attempt_at": now.Unix(), "last_error": message}
	_ = m.runLocalWrite(ctx, localWriteBackground, func(tx *gorm.DB) error {
		res := tx.Model(&GroupGovernanceRealtimePublication{}).Where("id=?", 1).Updates(updates)
		if res.Error == nil && res.RowsAffected == 0 {
			return tx.Model(&GroupGovernanceRealtimeState{}).Where("id=?", 1).Updates(updates).Error
		}
		return res.Error
	})
}

func (m *Monitor) loadGroupGovernanceRealtime(ctx context.Context) (*ggRealtimeReport, error) {
	state, err := loadGGRealtimeView(m.storeDB.WithContext(ctx))
	if err != nil {
		return nil, err
	}
	if !state.Found {
		return &ggRealtimeReport{Status: "pending", Note: "后台尚未生成近期指标；页面读取不会触发生产查询", Metrics: []ggMetrics{}, Actions: []ggAction{}}, nil
	}
	var report ggRealtimeReport
	if err := json.Unmarshal(state.Report, &report); err != nil {
		return nil, err
	}
	if report.Policy.ErrorVersion != groupGovernanceErrorVersion {
		// Both publication formats can retain old actions and conflict totals,
		// including reports without any channel rows. Keep their actual cutoff.
		return &ggRealtimeReport{Status: "pending", Through: report.Through, GeneratedAt: report.GeneratedAt, Policy: groupGovernancePolicy(),
			Note: "错误归责规则已更新，等待后台按同窗证据重新发布渠道指标", Channels: []ggChannelMetrics{}, Actions: []ggAction{}}, nil
	}
	if report.Version != groupGovernancePolicy().Version {
		report.Status = "deferred"
		report.Note = "统计窗口规则已升级，等待后台按渠道重新计算；保留已有指标及其原统计范围。"
	}
	if report.Policy.FRTRuleVersion != ggFRTRuleVersion {
		report.Status = "deferred"
		report.Note = "首字 P50 规则等待后台重新计算，当前保留此前的窗口和已确认错误。"
		for i := range report.Channels {
			c := &report.Channels[i]
			c.SpeedState = "unknown"
			c.SpeedMissing = []string{"首字 P50 规则等待本地分钟事实重新计算"}
			for j := range c.Evidence {
				e := &c.Evidence[j]
				rules := e.Rules[:0]
				for _, r := range e.Rules {
					if !ggSpeedRule(r.ID) {
						rules = append(rules, r)
					}
				}
				e.Rules = rules
			}
		}
	}
	if report.Channels == nil {
		// An older publication contains mixed model windows. Never relabel it
		// as channel totals; the existing background worker will replace it.
		report.Status = "pending"
		report.Note = "渠道汇总等待后台按同一窗口更新；页面不会触发生产查询"
		report.Actions = []ggAction{}
		report.AdjustmentCount, report.PauseCount, report.IncreaseCount = 0, 0, 0
		report.AdviceReady = false
	}
	if state.LastError != "" {
		report.Status = "deferred"
		report.Note = state.LastError
	}
	if time.Now().Unix()-state.UpdatedAt > groupGovernancePolicy().StaleSeconds {
		report.Status = "stale"
		report.Note = "后台近期指标未更新；已知故障保留，旧建议暂停执行"
	}
	if report.Status == "stale" || report.Status == "deferred" {
		// Keep evidence but withdraw executable suggestions when the publication
		// itself is stale. No refresh can count as a recovery minute.
		report.Actions = []ggAction{}
		report.AdjustmentCount = 0
		report.PauseCount = 0
		report.IncreaseCount = 0
		report.AdviceReady = false
		for i := range report.Channels {
			report.Channels[i].Stale = true
			report.Channels[i].Status = "stale"
			report.Channels[i].Actions = nil
			ggExplainChannel(&report.Channels[i], &report)
		}
	}
	return &report, nil
}

func (m *Monitor) applyGroupGovernanceConfig(report *ggRealtimeReport, snapshot GroupGovernanceState, now time.Time) {
	report.ConfigAt = snapshot.LastSuccessAt
	// A failed attempt keeps the previous snapshot (only a success replaces it),
	// so the snapshot's age alone decides staleness. Treating any failed attempt
	// as stale paused advice for minutes after a single queue timeout although
	// the configuration was minutes old.
	configStale := snapshot.LastSuccessAt == 0 || now.Unix()-snapshot.LastSuccessAt > int64(groupGovernanceInterval(m.cfg.GroupGovernanceSyncMinutes).Seconds()*2)
	report.ChannelMaxAge = int64(m.groupGovernanceChannelMaxAge().Seconds())
	report.ConfigReady = !configStale && m.groupGovernanceChannelCurrent(report.ChannelConfigAt, now)
	if !report.ConfigReady {
		report.Status = "pending"
		report.Note += " 渠道配置尚未更新，暂不能确认调整范围；保留已有指标及其实际截止时间。"
	}
	failed := m.modelReportCollectionFailed(false)
	for i := range report.Metrics {
		v := &report.Metrics[i]
		v.Stale = v.Stale || failed
		v.ConfigCurrent = v.ConfigCurrent && report.ConfigReady
		if !v.ConfigCurrent {
			v.Missing = append(v.Missing, "配置待更新：渠道配置尚未更新，暂不能确认调整范围")
			if v.Status == "unchanged" {
				v.Status = "pending"
			}
		}
		if v.Stale {
			v.Status = "stale"
			report.Status = "stale"
		}
	}
}

// ggReadBudgetError names an exhausted pass budget. The read and the publish
// transactions share it; when it runs out, database/sql ends the transaction
// and the next statement only reports "transaction has already been
// committed or rolled back".
func ggReadBudgetError(parent, ctx context.Context, err error) error {
	if err != nil && ctx.Err() != nil && parent.Err() == nil {
		return fmt.Errorf("近期指标读取或发布超过 %s 预算: %w", groupGovernanceReadBudget, ctx.Err())
	}
	return err
}
