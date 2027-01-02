package monitor

import (
	"encoding/json"
	"gorm.io/gorm"
	"strconv"
	"strings"
)

type acTokenRevision struct {
	Seq          int64
	ReportStatus string
	TokenMeterFinding
}

const acFindingFields = "f.source_epoch,f.log_id,f.current,f.risk,f.revision,f.occurred_at,f.user_id,f.published_at,f.severity,f.channel_id,f.model,f.event_key,f.evidence_grade,f.actual_quota,f.formula_delta,f.unit,f.subject,f.quota_per_unit,1 AS checked,CASE WHEN json_valid(f.rules_json) THEN f.rules_json ELSE '[]' END rules_json"

const acPublicationPage = " FROM ac_token_publication p CROSS JOIN token_meter_findings f ON f.source_epoch=p.epoch AND f.log_id=p.log_id AND f.revision=p.revision WHERE p.epoch=? AND p.seq>? AND p.seq<=? ORDER BY p.seq LIMIT ?"

// Read at most one page plus a lookahead. Legacy rowids can be reused below
// the upgrade boundary. Exclude those publications from the old domain and
// consume them only by their new sequence. Limit before any filtering.
func acTokenPage(db *gorm.DB, epoch string, pos int64, draft bool) ([]acTokenRevision, int64, bool, error) {
	var clock struct{ LegacyEnd, Seq int64 }
	if err := db.Table("ac_token_clock").Where("id=1").Take(&clock).Error; err != nil {
		return nil, pos, false, err
	}
	const fields = acFindingFields
	const wrap = "SELECT *, " + tokenMeterClassifySQL + " AS report_status FROM ("
	const end = ") ORDER BY seq"
	var page []acTokenRevision
	// Unsaved previews have no durable cursor and must work before any
	// enabled rule exists. Never store these physical positions on a rule.
	if draft {
		if err := db.Raw("SELECT coalesce(max(rowid),0) FROM token_meter_findings").Scan(&clock.Seq).Error; err != nil {
			return nil, pos, false, err
		}
		clock.LegacyEnd = clock.Seq
	}
	if pos > clock.Seq {
		return nil, pos, false, errWBConflict
	}
	if pos < clock.LegacyEnd {
		cols := fields
		if !draft {
			// Keep the row position, but mark the reused entry out of scope.
			const legacyEpoch = "CASE WHEN EXISTS(SELECT 1 FROM ac_token_publication p WHERE p.epoch=f.source_epoch AND p.log_id=f.log_id AND p.revision=f.revision) THEN '' ELSE f.source_epoch END AS source_epoch"
			cols = legacyEpoch + strings.TrimPrefix(fields, "f.source_epoch")
		}
		q := wrap + "SELECT f.rowid seq," + cols + " FROM token_meter_findings f WHERE f.rowid>? AND f.rowid<=? ORDER BY f.rowid LIMIT 101" + end
		if err := db.Raw(q, pos, clock.LegacyEnd).Scan(&page).Error; err != nil {
			return nil, pos, false, err
		}
		if len(page) > 100 {
			return page[:100], page[99].Seq, true, nil
		}
		pos = clock.LegacyEnd
	}
	if pos < clock.Seq {
		var next []acTokenRevision
		q := wrap + "SELECT p.seq," + fields + acPublicationPage + end
		if err := db.Raw(q, epoch, pos, clock.Seq, 101-len(page)).Scan(&next).Error; err != nil {
			return nil, pos, false, err
		}
		page = append(page, next...)
	}
	if len(page) > 100 {
		return page[:100], page[99].Seq, true, nil
	}
	return page, clock.Seq, false, nil
}

// Preview current risks published from the last complete minute through now,
// including late revisions. Bound physical input before potentially sparse
// scope/category filters and explicitly disclose unfinished coverage.
func acTokenPreview(db *gorm.DB, epoch string, now int64) ([]acTokenRevision, bool, error) {
	const budget = 1000
	var page []acTokenRevision
	const q = "SELECT source_epoch,log_id,current,risk,revision,occurred_at,user_id,published_at,severity,channel_id,model,event_key,evidence_grade,actual_quota,formula_delta,unit,subject,quota_per_unit,CASE WHEN json_valid(rules_json) THEN rules_json ELSE '[]' END rules_json,'candidate' report_status FROM token_meter_findings INDEXED BY ac_token_preview WHERE source_epoch=? AND current=1 AND risk=1 AND published_at>=? AND published_at<=? ORDER BY published_at DESC,log_id DESC LIMIT ?"
	err := db.Raw(q, epoch, acMinute(now)-60, now, budget+1).Scan(&page).Error
	return page[:min(len(page), budget)], len(page) > budget, err
}

func acInsideGap(gaps []tokenMeterRepairGap, at int64) bool {
	for _, g := range gaps {
		if g.From <= at && at < g.To {
			return true
		}
	}
	return false
}

func (m *Monitor) acTokens(db *gorm.DB, r acRule, last acCursor, now int64, preview bool) acBatch {
	main := db
	epoch := m.cfg.UsageFactsHistorySourceEpoch
	b := acBatch{Epoch: epoch, Status: "采集关闭或检测覆盖未知"}
	if !m.cfg.TokenMeterEnabled || epoch == "" {
		return b
	}
	if m.tokenMeterMigrating.Load() {
		b.Status = "Token 计量库迁移中"
		return b
	}
	if m.tokenMeterDB != nil && m.tokenMeterDB != m.storeDB {
		db = m.tokenMeterDB.WithContext(db.Statement.Context)
	}
	if last.Epoch != "" && last.Epoch != epoch || r.BaselineEpoch != "" && r.BaselineEpoch != epoch {
		b.Status = "来源切换，请重建规则基线"
		return b
	}
	var state TokenMeterState
	if db.Where("source_epoch=? AND task='assess'", epoch).Take(&state).Error != nil {
		return b
	}
	if r.Zone != "" {
		if !preview && !m.acWatchReady(db) {
			b.Status = "发布基线待同步"
			return b
		}
		if !acTokenPageReady(state, now) {
			b.Status = "检测滞后或失败，保留待核验位置"
			return b
		}
	}
	b.Through = state.Through
	if last.Epoch == "" && !preview {
		last.Position = r.Baseline
	}
	if r.ID == "" && last.Epoch == "" && !preview {
		if db.Raw("SELECT coalesce(max(rowid),0) FROM token_meter_findings").Scan(&b.Position).Error != nil {
			return b
		}
		last.Position = b.Position
	}
	var page []acTokenRevision
	var position int64
	if r.Zone == "token" && !preview && r.ID != "" {
		work, err := acReadWait(main, db, r, epoch, last.Position)
		if err != nil {
			return acBatch{Status: "待复核身份读取失败"}
		}
		b.scan = work
		last.Position = work.start
	}
	var more bool
	var err error
	if preview {
		page, more, err = acTokenPreview(db, epoch, now)
	} else {
		page, position, more, err = acTokenPage(db, epoch, last.Position, r.ID == "")
	}
	if err != nil {
		return acBatch{Status: "候选读取失败或发布序号回退"}
	}
	b.Position = position
	b.Status = "ok"
	if b.scan != nil {
		page = append(b.scan.retry, page...)
	}
	if more || state.Through <= 0 || state.Through < acMinute(now)-tokenMeterSealDelay || state.Error != "" {
		b.Status = "partial"
	}
	var gaps []tokenMeterRepairGap
	if r.Zone != "" {
		from, to := state.Through-60, state.Through-1
		for _, v := range page {
			from, to = min(from, v.OccurredAt), max(to, v.OccurredAt)
		}
		gaps, err = tokenMeterReportRepairGaps(db, epoch, from, to+1)
		if err != nil {
			return acBatch{Status: "修补覆盖读取失败，保留待核验位置"}
		}
		if len(gaps) > 0 {
			b.Status = "partial"
		}
	}
	for _, row := range page {
		if b.scan != nil && len(b.Facts) == 100 && row.Seq > b.scan.start {
			b.Position = row.Seq - 1
			b.Status = "partial"
			break
		}
		if row.SourceEpoch != epoch || !row.Current || !acAllowed(r.Scope, strconv.FormatInt(row.UserID, 10)) {
			continue
		}
		if r.Zone != "" && row.Risk && row.OccurredAt >= r.Effective && (row.OccurredAt >= state.Through || row.PublishedAt > now || acInsideGap(gaps, row.OccurredAt)) {
			b.Status = "partial"
			if b.scan != nil && row.Seq > b.scan.start {
				b.Facts = append(b.Facts, acFact{deferred: true, publication: row.Seq, candidate: &acCandidate{LogID: row.LogID, Revision: row.Revision, Occurred: row.OccurredAt}})
			}
			continue
		}
		hits, parseErr := acFindingHits(row.RulesJSON, r.Category)
		if parseErr != nil {
			return acBatch{Status: "候选规则解析失败"}
		}
		hit := row.ReportStatus == "candidate" && (r.Severity == "" || r.Severity == row.Severity) && (r.Category == "" || len(hits) > 0)
		if !hit && row.Revision <= 1 {
			continue
		}
		key := "候选 " + wbDigest("ac/subj", epoch, strconv.FormatInt(row.LogID, 10))[:20]
		if r.Zone != "" {
			f := acFact{Subject: key, Stamp: row.Revision, Through: row.PublishedAt, Hit: hit, Revised: !hit, Historical: row.OccurredAt < r.Effective}
			b.Facts = append(b.Facts, acCandidateFact(row, hits, f))
			continue
		}
		b.Facts = append(b.Facts, acFact{Subject: key, Stamp: row.Revision, Through: row.PublishedAt, Hit: hit, Revised: !hit, Historical: row.OccurredAt < r.Effective || b.Status != "ok", Evidence: "修订 " + strconv.FormatInt(row.Revision, 10) + " · " + row.Severity + " · " + strings.Join(hits, "、") + " · 不代表已确认损失"})
	}
	return b
}

func acFindingHits(raw, category string) ([]string, error) {
	var rules []struct{ Code, Status string }
	if err := json.Unmarshal([]byte(raw), &rules); err != nil {
		return nil, err
	}
	var hits []string
	for _, rule := range rules {
		if rule.Status == "hit" && (category == "" || category == rule.Code) {
			hits = append(hits, rule.Code)
		}
	}
	return hits, nil
}
