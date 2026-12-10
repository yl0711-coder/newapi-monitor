package monitor

// Only the existing bounded minute collector writes this projection. Pages do
// not collect errors. No raw request body, credential or customer name is kept.
import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/observability"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Version 10 excludes contradictory delivery milestones from attribution.
const groupGovernanceErrorVersion = 10

// SQLite's default trim removes only ASCII space. Match strings.TrimSpace
// in newGGErrorProjection, including the Unicode White_Space characters.
const ggMinuteKeyWhitespace = "\t\n\v\f\r \u0085\u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000"

// Display counts remain split by HTTP status. A continuous unavailable run
// still uses the same cause identity as before the status split.
func ggUnavailableMinuteReason(reasons []ggErrorReason, requests int64) (ggErrorReason, bool) {
	var out ggErrorReason
	key := ""
	for _, reason := range reasons {
		if !reason.Attributed || !reason.Unavailable || reason.Count <= 0 {
			return out, false
		}
		identity := reason
		identity.Status = 0
		next := ggErrorReasonKey(identity)
		if key != "" && next != key {
			return out, false
		}
		key = next
		if out.Count == 0 {
			out = reason
			out.Count = 0
			out.Samples = nil
		}
		out.Count += reason.Count
		for _, sample := range reason.Samples {
			if len(out.Samples) < 6 {
				out.Samples = append(out.Samples, sample)
			}
		}
	}
	return out, key != "" && out.Count == requests && requests > 0
}

type GroupGovernanceErrorMinute struct {
	BucketTs    int64  `gorm:"primaryKey;autoIncrement:false"`
	ChannelID   int    `gorm:"primaryKey;autoIncrement:false"`
	Grp         string `gorm:"primaryKey;size:64"`
	Model       string `gorm:"primaryKey;size:128"`
	Failed      int64
	Anomaly     int64
	FailedRead  int64
	AnomalyRead int64
	Version     int
	CapturedAt  int64
	ReasonsJSON string `gorm:"type:text"`
}

type ggErrorSample struct {
	LogID     int64  `json:"log_id"`
	RequestID string `json:"request_id"`
	CreatedAt int64  `json:"created_at"`
	Model     string `json:"model,omitempty"`
}
type ggErrorReason struct {
	Direct             bool                        `json:"direct,omitempty"`
	Source             string                      `json:"source,omitempty"`
	Basis              string                      `json:"basis,omitempty"`
	Status             int                         `json:"status,omitempty"`
	Variant            string                      `json:"variant,omitempty"`
	FaultClass         observability.FaultClass    `json:"fault_class,omitempty"`
	EvidenceLevel      observability.EvidenceLevel `json:"evidence_level,omitempty"`
	ResponsibilityCode string                      `json:"responsibility_code,omitempty"`
	Missing            []string                    `json:"missing,omitempty"`
	RuleVersion        string                      `json:"rule_version,omitempty"`
	RuleID             string                      `json:"rule_id"`
	Code               string                      `json:"code"`
	Reason             string                      `json:"reason"`
	Responsibility     string                      `json:"responsibility"`
	Count              int64                       `json:"count"`
	attemptRefs        []string                    // Local projection only. Omitted from reports and control snapshots.
	sampleRefs         []string                    // Parallel to Samples, used only for the local attempt join.
	DuplicateRows      int64                       `json:"duplicate_rows,omitempty"`
	Attributed         bool                        `json:"attributed"`
	Pending            bool                        `json:"pending"`
	Unavailable        bool                        `json:"unavailable"`
	Capacity           bool                        `json:"capacity"`
	Samples            []ggErrorSample             `json:"samples"`
}

// Keep the HTTP outcome and classification on every aggregation boundary.
// Counts still belong to attempts; splitting their explanation adds no errors.
func ggErrorReasonKey(r ggErrorReason) string {
	return fmt.Sprintf("%s\x00%s\x00%s\x00%s\x00%d\x00%s\x00%s\x00%s\x00%s\x00%s\x00%s\x00%t\x00%t\x00%t\x00%t\x00%t",
		r.RuleID, r.RuleVersion, r.Variant, r.Code, r.Status, r.FaultClass, r.EvidenceLevel, r.ResponsibilityCode, strings.Join(r.Missing, "\x1f"), r.Responsibility, r.Reason, r.Attributed, r.Pending, r.Unavailable, r.Capacity, r.Direct)
}

type ggMetricKey struct {
	Group, Model string
	Channel      int
}
type ggMinuteKey struct {
	ggMetricKey
	At int64
}
type ggErrorProjection struct {
	rows     map[ggMinuteKey]*GroupGovernanceErrorMinute
	reasons  map[ggMinuteKey]map[string]*ggErrorReason
	seenRows map[int64]bool
	seen     map[ggMinuteKey]map[string]*ggErrorReason
}

func newGGErrorProjection(batch []CapacityUserMinuteSample) *ggErrorProjection {
	p := &ggErrorProjection{rows: map[ggMinuteKey]*GroupGovernanceErrorMinute{}, reasons: map[ggMinuteKey]map[string]*ggErrorReason{}, seenRows: map[int64]bool{}, seen: map[ggMinuteKey]map[string]*ggErrorReason{}}
	for _, r := range batch {
		k := ggMinuteKey{ggMetricKey{strings.TrimSpace(r.Grp), strings.TrimSpace(r.ModelName), r.ChannelID}, r.BucketTs}
		if p.rows[k] == nil {
			p.rows[k] = &GroupGovernanceErrorMinute{BucketTs: k.At, Grp: k.Group, Model: k.Model, ChannelID: k.Channel, Version: groupGovernanceErrorVersion}
		}
		p.rows[k].Failed += r.Failed
		p.rows[k].Anomaly += r.Anomaly
	}
	return p
}

func (p *ggErrorProjection) observe(r LogChainRow, f logChainFault) {
	f = logChainAttachUnifiedFault(r, f)
	k := ggMinuteKey{ggMetricKey{strings.TrimSpace(r.Group), strings.TrimSpace(r.ModelName), int(r.ChannelID)}, r.CreatedAt / 60 * 60}
	row := p.rows[k]
	if row == nil {
		return
	}
	observationKey := ggErrorObservationKey(r, f)
	if r.ID > 0 && p.seenRows[r.ID] {
		return
	}
	if p.seen[k] == nil {
		p.seen[k] = map[string]*ggErrorReason{}
	}

	if p.reasons[k] == nil {
		p.reasons[k] = map[string]*ggErrorReason{}
	}
	e := f.Unified
	party := logChainNormalizeResponsibility(e.Responsibility)
	reason := ggErrorReason{RuleID: e.RuleID, RuleVersion: e.RuleVersion, Variant: e.Variant, FaultClass: e.FaultClass,
		ResponsibilityCode: string(party), Responsibility: logChainResponsibilityLabel(party),
		EvidenceLevel: e.EvidenceLevel, Code: e.ErrorCode, Status: e.UpstreamStatus, Source: e.Source, Basis: e.Basis,
		Reason: e.Reason, Missing: append([]string(nil), e.Missing...), Direct: e.Direct, Attributed: e.GovernanceEligible,
		Pending:  !e.GovernanceEligible && (!party.AssignsBlame() || e.EvidenceLevel != observability.EvidenceExact),
		Capacity: e.GovernanceEligible && e.Capacity, Unavailable: e.GovernanceEligible && e.Unavailable}
	if reason.Reason == "" {
		reason.Reason = "分钟统计将此尝试计为交付异常；同次请求的客户排障规则未给出故障原因，需核对请求路径、流结束状态和交付证据"
	}
	if reason.Responsibility == "" {
		reason.Responsibility = "待查"
	}
	key := ggErrorReasonKey(reason)
	observationKey += "\x00" + key
	previous := p.seen[k][observationKey]
	if r.ID == 0 && previous != nil {
		return
	}
	p.seenRows[r.ID] = true
	if r.Type == 5 {
		row.FailedRead++
	} else {
		row.AnomalyRead++
	}
	if previous != nil {
		previous.DuplicateRows++
		return
	}
	v := p.reasons[k][key]
	if v == nil {
		v = &reason
		p.reasons[k][key] = v
	}
	ref := ""
	if e.RequestID != "" && e.AttemptID != "" {
		ref = ggAttemptDigest(e.RequestID, e.AttemptID)
		v.attemptRefs = append(v.attemptRefs, ref)
	}
	p.seen[k][observationKey] = v
	v.Count++
	for _, sample := range v.Samples {
		if r.RequestID != "" && sample.RequestID == r.RequestID {
			return
		}
	}
	if len(v.Samples) < 3 {
		v.Samples = append(v.Samples, ggErrorSample{LogID: r.ID, RequestID: logChainDiagnosticSafeText(r.RequestID, 192), CreatedAt: r.CreatedAt})
		v.sampleRefs = append(v.sampleRefs, ref)
	}
}

func ggAttemptDigest(root, attempt string) string {
	// Length-prefix the root to keep the two ID namespaces unambiguous.
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d:%s%s", len(root), root, attempt)))
	return base64.RawURLEncoding.EncodeToString(sum[:16])
}

type ggStoredErrorReason struct {
	ggErrorReason
	AttemptRefs []string `json:"attempt_refs,omitempty"`
	SampleRefs  []string `json:"sample_refs,omitempty"`
}

func ggMarshalStoredErrorReasons(reasons []ggErrorReason) ([]byte, error) {
	out := make([]ggStoredErrorReason, 0, len(reasons))
	for _, reason := range reasons {
		sort.Strings(reason.attemptRefs)
		out = append(out, ggStoredErrorReason{ggErrorReason: reason, AttemptRefs: reason.attemptRefs, SampleRefs: reason.sampleRefs})
	}
	return json.Marshal(out)
}

func ggErrorObservationKey(r LogChainRow, f logChainFault) string {
	attempt := strings.TrimSpace(f.Unified.AttemptID)
	request := strings.TrimSpace(r.RequestID)
	if request == "" || attempt == "" {
		return fmt.Sprintf("log:%d\x00attempt:%s", r.ID, attempt)
	}
	return "request:" + request + "\x00attempt:" + attempt
}

// Rebuild at most one outdated or incomplete minute per background turn.
// Reuse local denominators and the existing source slot; do not recalculate or
// publish customer-maintenance facts from this governance-only replay.
func (m *Monitor) rebuildGroupGovernanceErrorMinute(parent context.Context, now int64) error {
	if m.prodDB == nil || m.storeDB == nil || m.cfg.LocalSnapshotOnly || !m.cfg.GroupGovernanceEnabled || !(m.cfg.CapacityEnabled || m.cfg.CustomerHealthSourceEnabled) {
		return nil
	}
	if !m.groupGovernanceRepairMu.TryLock() {
		return nil
	}
	defer m.groupGovernanceRepairMu.Unlock()
	ctx, cancel := context.WithTimeout(parent, 3*time.Second)
	defer cancel()
	var candidate struct{ BucketTs int64 }
	find := func(from, to int64) *gorm.DB {
		return m.storeDB.WithContext(ctx).Raw(`WITH expected AS (
			SELECT bucket_ts, COALESCE(channel_id,0) AS channel, TRIM(COALESCE(grp,''),?) AS group_key,
			       TRIM(COALESCE(model_name,''),?) AS model_key, SUM(COALESCE(failed,0)) AS failed, SUM(COALESCE(anomaly,0)) AS anomaly
			FROM capacity_user_minute_samples WHERE bucket_ts>=? AND bucket_ts<?
			GROUP BY bucket_ts, channel, group_key, model_key
		)
		SELECT f.bucket_ts FROM expected f WHERE NOT EXISTS (
			SELECT 1 FROM group_governance_error_minutes e WHERE e.bucket_ts=f.bucket_ts AND e.channel_id=f.channel
			  AND e.grp=f.group_key AND e.model=f.model_key AND e.version=?
			  AND e.failed=f.failed AND e.failed_read=f.failed AND e.anomaly=f.anomaly AND e.anomaly_read=f.anomaly
		) ORDER BY f.bucket_ts DESC LIMIT 1`, ggMinuteKeyWhitespace, ggMinuteKeyWhitespace, from, to, groupGovernanceErrorVersion).Scan(&candidate)
	}
	end := now / 60 * 60
	start := end - 3600
	before := m.groupGovernanceRepairBefore
	if before <= start || before >= end {
		before = end
	}
	result := find(start, before)
	if result.Error == nil && result.RowsAffected == 0 && before < end {
		result = find(before, end)
	}
	if result.Error != nil || result.RowsAffected == 0 {
		return result.Error
	}
	// Advance even when this minute fails before it can publish a projection.
	m.groupGovernanceRepairBefore = candidate.BucketTs
	var batch []CapacityUserMinuteSample
	if err := m.storeDB.WithContext(ctx).Where("bucket_ts=?", candidate.BucketTs).Limit(customerHealthClassificationRows + 1).Find(&batch).Error; err != nil {
		return err
	}
	if len(batch) > customerHealthClassificationRows {
		return errCustomerHealthClassificationBudget
	}
	projection := newGGErrorProjection(batch)
	release, err := m.acquireBackgroundSourceLow(ctx)
	if err != nil {
		return err
	}
	err = classifyCustomerHealthErrors(ctx, m.prodDB, candidate.BucketTs, candidate.BucketTs+60, batch, projection.observe)
	if err == nil {
		projection.collectDelivery(ctx, m.prodDB, candidate.BucketTs, candidate.BucketTs+60)
	}
	release()
	if err != nil {
		return err
	}
	return m.storeDB.WithContext(ctx).Transaction(func(tx *gorm.DB) error { return projection.publish(tx, now) })
}

// Delivery details are optional and use the SAME source slot and deadline as
// the minute collector. A failure never invalidates customer-health or FRT.
// The predicate is the same as the minute denominator, not a broad 4xx/5xx list.
func (p *ggErrorProjection) collectDelivery(ctx context.Context, db *sql.DB, from, to int64) {
	var expected int64
	for _, r := range p.rows {
		expected += r.Anomaly
	}
	if expected == 0 || expected > customerHealthClassificationRows {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	query := `SELECT /*+ MAX_EXECUTION_TIME(1500) */ id,created_at,user_id,COALESCE(channel_id,0),COALESCE(model_name,''),COALESCE(` + "`group`" + `,''),
 COALESCE(request_id,''),SUBSTR(COALESCE(content,''),1,16385),SUBSTR(COALESCE(other,''),1,32769),
 COALESCE(prompt_tokens,0),COALESCE(completion_tokens,0),quota,COALESCE(is_stream,0)
 FROM logs WHERE created_at>=? AND created_at<? AND type=2 AND NOT (` + channelTestLogPredicateSQL() + `) AND ` + deliveryAnomalySQL() + ` ORDER BY created_at,id LIMIT 2049`
	rows, err := db.QueryContext(ctx, query, from, to)
	if err != nil {
		return
	}
	defer rows.Close()
	type observation struct {
		r LogChainRow
		f logChainFault
	}
	var observations []observation
	bytes := 0
	for rows.Next() {
		var r LogChainRow
		var other string
		var quota sql.NullInt64
		r.Type = 2
		if rows.Scan(&r.ID, &r.CreatedAt, &r.UserID, &r.ChannelID, &r.ModelName, &r.Group, &r.RequestID, &r.Content, &other, &r.PromptTokens, &r.CompletionTokens, &quota, &r.IsStream) != nil {
			return
		}
		if quota.Valid {
			value := quota.Int64
			r.Quota = &value
			r.QuotaPresent = true
		}
		bytes += len(r.Content) + len(other)
		if bytes > customerHealthClassificationBytes || len(observations) >= customerHealthClassificationRows || len(r.Content) > 16384 || len(other) > 32768 {
			return
		}
		r.DiagnosticFacts = logChainParseDiagnosticAcquisitionFacts(r.Content, other, "logs", r.CreatedAt)
		if o := parseLogOther(other); o != nil {
			r.RequestPath = o.RequestPath
			r.EndReason = o.StreamStatus.EndReason
			r.StreamErrorCount = o.StreamStatus.ErrorCount
			r.FirstByteMs = int64(o.FRT)
			r.BillingSource = o.BillingSource
		}
		r.AnomalyTags = logChainAnomalyTagsKnown(r, quota.Int64, quota.Valid)
		observations = append(observations, observation{r, logChainAttributeFaultWithEvidence(r, r.AnomalyTags)})
	}
	if rows.Err() != nil || int64(len(observations)) != expected {
		return
	}
	counts := map[ggMinuteKey]int64{}
	for _, o := range observations {
		k := ggMinuteKey{ggMetricKey{strings.TrimSpace(o.r.Group), strings.TrimSpace(o.r.ModelName), int(o.r.ChannelID)}, o.r.CreatedAt / 60 * 60}
		counts[k]++
	}
	for k, n := range counts {
		if p.rows[k] == nil || p.rows[k].Anomaly != n {
			return
		}
	}
	for _, o := range observations {
		p.observe(o.r, o.f)
	}
}

func (p *ggErrorProjection) publish(tx *gorm.DB, now int64) error {
	if len(p.rows) > 6000 {
		return fmt.Errorf("governance error minute batch exceeds 6000 rows")
	}
	rows := make([]GroupGovernanceErrorMinute, 0, len(p.rows))
	for k, r := range p.rows {
		// A concurrent source append or classification budget failure cannot
		// certify a partial numerator. Known complete populations are atomic.
		if r.FailedRead != r.Failed || r.AnomalyRead > r.Anomaly {
			continue
		}
		var reasons []ggErrorReason
		for _, v := range p.reasons[k] {
			reasons = append(reasons, *v)
		}
		sort.Slice(reasons, func(i, j int) bool { return ggErrorReasonKey(reasons[i]) < ggErrorReasonKey(reasons[j]) })
		b, err := ggMarshalStoredErrorReasons(reasons)
		if err != nil {
			return err
		}
		if len(b) > 256*1024 {
			return fmt.Errorf("governance reason projection exceeds bound")
		}
		r.ReasonsJSON = string(b)
		r.CapturedAt = now
		rows = append(rows, *r)
	}
	if len(rows) == 0 {
		return nil
	}
	return tx.Clauses(clause.OnConflict{UpdateAll: true}).CreateInBatches(rows, 100).Error
}
