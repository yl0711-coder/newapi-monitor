package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/metering"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const tokenMeterRuleVersion = metering.RuleVersion
const tokenMeterPeerLimit = 192
const tokenMeterReferenceLimit = 100000

// A historical channel domain proves routing. Its independence from another
// domain requires a separate, effective-dated operator attestation.
type tokenMeterVerifiedSource struct {
	Epoch  string `json:"source_epoch"`
	Domain string `json:"domain"`
	Group  string `json:"provider_group"`
	From   int64  `json:"from"`
	To     int64  `json:"to"`
}

func parseTokenMeterVerifiedSources(raw string) []tokenMeterVerifiedSource {
	var records []tokenMeterVerifiedSource
	if len(raw) > 65536 || json.Unmarshal([]byte(raw), &records) != nil || len(records) > 256 {
		return nil
	}
	for _, r := range records {
		label, ok := cwBusinessLabel(r.Group, 96)
		if !ok || label == "" || label != r.Group || r.Epoch == "" || len(r.Epoch) > 96 || r.Domain == "" || normalizeChannelBaseDomain("https://"+r.Domain) != r.Domain || r.From <= 0 || r.To <= r.From {
			return nil
		}
	}
	return records
}

func (m *Monitor) tokenMeterSample(o TokenMeterObservation) (metering.Sample, error) {
	s := metering.Sample{SourceEpoch: o.SourceEpoch, LogID: o.LogID, CreatedAt: o.CreatedAt, ArrivedAt: o.ArrivedAt, UserID: o.UserID, ChannelID: o.ChannelID,
		Model: o.Model, MappedModel: o.MappedModel, Group: o.GroupName, Path: o.Route, Encoding: o.EdgeEncoding, ConfigVersion: o.ConfigVersion,
		Stream: o.Stream, Quota: o.Quota, Excluded: o.Excluded}
	for _, v := range m.cfg.TokenMeterVerifiedSources {
		if v.Epoch == o.SourceEpoch && v.Domain == o.Supplier && o.CreatedAt >= v.From && o.CreatedAt < v.To {
			if s.Provider != "" && s.Provider != v.Group {
				s.Provider = ""
				break
			}
			s.Provider = v.Group
		}
	}
	if o.LinkStatus == "linked" && o.EdgeStatus != nil && *o.EdgeStatus == 200 && o.EdgeState == "valid" {
		s.RequestBytes = o.EdgeBytes
	}
	var err error
	s.Snapshot, err = tokenUsageSnapshot(o.UsageJSON)
	return s, err
}

// One bounded primary-store lookup per branch. Filter comparable dimensions
// before applying the limit; disclose overflow instead of using a low bound
// taken from an incomplete sample set.
func (m *Monitor) tokenMeterPeers(ctx context.Context, o TokenMeterObservation, now, forward int64) ([]metering.Sample, bool, error) {
	if o.EdgeBytes == nil || *o.EdgeBytes <= 0 || o.Stream == nil || o.Model == "" || o.UserID <= 0 || o.LinkStatus != "linked" {
		return nil, false, nil
	}
	db := m.tokenMeterStore().WithContext(ctx)
	var result []metering.Sample
	truncated := false
	for branch, span := range [][2]int64{{o.CreatedAt - 3600, o.CreatedAt + forward}, {o.CreatedAt - 7*86400, o.CreatedAt - 3601}} {
		var obs []TokenMeterObservation
		low, high := metering.ReferenceSizeRange(*o.EdgeBytes, branch == 1)
		q := db.Where("source_epoch=? AND user_id=? AND model=? AND group_name=? AND protocol=? AND created_at BETWEEN ? AND ?", o.SourceEpoch, o.UserID, o.Model, o.GroupName, o.Protocol, span[0], span[1]).
			Where("log_id<>? AND channel_id>0 AND channel_id<>? AND stream=? AND mapped_model=? AND route=? AND config_version=? AND price_json=? AND subject=? AND arrived_at<=? AND checked_at>0 AND excluded=0 AND link_status='linked' AND edge_status=200 AND edge_state='valid' AND edge_encoding=? AND edge_bytes BETWEEN ? AND ? AND json_extract(edge_json,'$.route')=route AND json_extract(usage_json,'$.total')>0",
				o.LogID, o.ChannelID, *o.Stream, o.MappedModel, o.Route, o.ConfigVersion, o.PriceJSON, o.Subject, now, o.EdgeEncoding, low, high)
		if err := q.Order("created_at DESC,log_id DESC").Limit(tokenMeterPeerLimit + 1).Find(&obs).Error; err != nil {
			return nil, false, err
		}
		if len(obs) > tokenMeterPeerLimit {
			truncated = true
			obs = obs[:tokenMeterPeerLimit]
		}
		for _, p := range obs {
			s, err := m.tokenMeterSample(p)
			if err != nil {
				return nil, false, err
			}
			result = append(result, s)
		}
		if len(result) > 0 {
			break // Historical fallback cannot replace a contemporary control.
		}
	}
	return result, truncated, nil
}

// Only a recorded nonzero effective boundary can certify historical ownership.
// The legacy baseline at hour zero and today's editable directory cannot.
func (m *Monitor) tokenMeterSupplier(ctx context.Context, channel, at int64) (string, error) {
	return tokenMeterSupplierAt(m.storeDB.WithContext(ctx), channel, at)
}

func tokenMeterSupplierAt(db *gorm.DB, channel, at int64) (string, error) {
	var periods []FinanceChannelDomainPeriod
	err := db.Where("channel_id=? AND from_hour_ts>0 AND from_hour_ts<=?", channel, at).Order("from_hour_ts DESC").Limit(1).Find(&periods).Error
	if err != nil || len(periods) == 0 {
		return "", err
	}
	domain, ok := cwBusinessLabel(periods[0].Domain, 253)
	if !ok || domain == "" || normalizeChannelBaseDomain("https://"+domain) != domain {
		return "", nil
	}
	return domain, nil
}

type tokenMeterDecision struct {
	saved, initial, unchanged bool
	before                    TokenMeterObservation
	o                         TokenMeterObservation
	f                         *TokenMeterFinding
	ref                       *TokenMeterReference
	peerChanged               bool
}

func (m *Monitor) decideTokenMeter(ctx context.Context, o TokenMeterObservation, edge tokenMeterEntry, now int64) (tokenMeterDecision, error) {
	return m.decideTokenMeterWithPolicy(ctx, o, edge, now, m.tokenMeterRulePolicy(o.SourceEpoch))
}

// tokenMeterPriorReference finds the frozen control set to reuse for o, or nil.
// requestBytes must be positive. old is the observation before this decision.
func (m *Monitor) tokenMeterPriorReference(ctx context.Context, o, old TokenMeterObservation, scope string, requestBytes, now, forward, firstPublishedAt int64, cited []string) (*metering.Reference, string, error) {
	low, high := metering.ReferenceSizeRange(requestBytes, false)
	var prior []TokenMeterReference
	// A byte-range lookup may straddle a storage bucket. Verify the
	// frozen controls themselves against the current row before reuse.
	var buckets []string
	for i := low / 64; i <= high/64; i++ {
		buckets = append(buckets, tokenMeterProjectionHash([]any{scope, i}))
	}
	var own []string
	db := m.tokenMeterStore().WithContext(ctx)
	if old.CheckedAt > 0 {
		if err := db.Model(&TokenMeterFinding{}).Where("source_epoch=? AND log_id=? AND current=1 AND occurred_at=? AND correlation_scope=? AND result_hash=? AND reference_version<>''", o.SourceEpoch, o.LogID, o.CreatedAt, scope, old.CheckHash).Pluck("reference_version", &own).Error; err != nil {
			return nil, "", err
		}
	}
	histLow, histHigh := metering.ReferenceSizeRange(requestBytes, true)
	// A retention deadline concerns storage only. A reference never
	// bound to this request still has to meet its occurrence window.
	if err := db.Where("bucket_key IN ? AND expires_at>? AND (version IN ? OR (frozen=0 AND (created_at<? OR (created_at=? AND version IN ?))))", buckets, now, own, firstPublishedAt, firstPublishedAt, cited).
		Where(`(version IN ? OR NOT EXISTS (SELECT 1 FROM json_each(samples_json,'$.samples') sample
WHERE json_extract(sample.value,'$.created_at') NOT BETWEEN
CASE json_extract(samples_json,'$.kind') WHEN 'historical' THEN ? ELSE ? END AND
CASE json_extract(samples_json,'$.kind') WHEN 'historical' THEN ? ELSE ? END))`, own, o.CreatedAt-7*86400, o.CreatedAt-3600, o.CreatedAt-3601, o.CreatedAt+forward).
		Where(`NOT EXISTS (SELECT 1 FROM json_each(samples_json,'$.samples') sample
WHERE json_extract(sample.value,'$.request_bytes') NOT BETWEEN
CASE json_extract(samples_json,'$.kind') WHEN 'historical' THEN ? ELSE ? END AND
CASE json_extract(samples_json,'$.kind') WHEN 'historical' THEN ? ELSE ? END)`, histLow, low, histHigh, high).
		Clauses(clause.OrderBy{Expression: clause.Expr{SQL: "CASE WHEN version IN ? THEN 0 ELSE 1 END, created_at DESC,version DESC", Vars: []any{own}}}).Limit(1).Find(&prior).Error; err != nil {
		return nil, "", err
	}
	if len(prior) == 0 {
		return nil, "", nil
	}
	var ref metering.Reference
	if err := json.Unmarshal([]byte(prior[0].SamplesJSON), &ref); err != nil {
		return nil, "", err
	}
	return &ref, prior[0].Version, nil
}

// A first decision never looks ahead, including for a historical debit.
// On recovery compare once at the latest elapsed horizon, without replaying
// stale 5/10 minute timers. Entry and policy tickets are handled separately.
func (o TokenMeterObservation) comparisonHorizon(now int64) int64 {
	if o.FirstCheckedAt > 0 {
		for _, delta := range [...]int64{3600, 600, 300} {
			if now-o.CreatedAt >= delta {
				return delta
			}
		}
	}
	return 0
}

// scheduleNextTokenMeterCheck stamps this check and picks the next comparison
// phase (5 min, 10 min, 1 h). A successful empty indexed lookup
// with a working change journal is woken by an arriving witness. Retain a
// final expiry check. Missing journal, failed and partial reads retry in 60s.
func (o *TokenMeterObservation) scheduleNextTokenMeterCheck(edge tokenMeterEntry, now, forward int64) {
	if o.FirstCheckedAt == 0 {
		o.FirstCheckedAt = now
	}
	o.CheckedAt = now
	// After the final comparison phase, the source repair and edge journal
	// own future changes. Settled rows do not refill tomorrow's work queue.
	o.NextCheckAt = math.MaxInt64
	o.NextPhase = 4
	for i, delta := range []int64{300, 600, 3600} {
		if forward < delta {
			o.NextPhase = i + 1
			o.NextCheckAt = max(now+1, o.CreatedAt+delta)
			break
		}
	}
	if edge.Status == "pending" && edge.journal && !edge.ReadTruncated {
		o.NextCheckAt = min(o.NextCheckAt, max(now+1, o.CreatedAt+tokenEntryLifetime+1))
		return
	}
	if (edge.Status == "pending" || edge.Status == "source_failed" || edge.Status == "truncated" || edge.ReadTruncated) && o.NextCheckAt > now+60 {
		o.NextCheckAt = now + 60
	}
}

// tokenMeterSeverity returns the finding severity and the strongest evidence
// level among hit rules (data_gap excluded).
func tokenMeterSeverity(a metering.Assessment) (string, string, map[string]string) {
	levels := map[string]int{"unavailable": 0, "inferred": 1, "correlated": 2, "exact": 3}
	severity, level := "watch", "unavailable"
	rules := map[string]string{}
	for _, r := range a.Rules {
		rules[r.Code] = r.Status
		if r.Code != "data_gap" && r.Status == "hit" && levels[r.Level] > levels[level] {
			level = r.Level
		}
	}
	if level == "correlated" || level == "exact" {
		severity = "SEV2"
	} else if a.Risk {
		severity = "SEV3"
	}
	return severity, level, rules
}

func (m *Monitor) decideTokenMeterWithPolicy(ctx context.Context, o TokenMeterObservation, edge tokenMeterEntry, now int64, policy tokenMeterRulePolicy) (tokenMeterDecision, error) {
	old := o
	o.LinkStatus, o.EdgeState, o.EdgeBytes, o.EdgeEncoding, o.EdgeAt, o.EdgeStatus = edge.Status, edge.LengthState, edge.Bytes, edge.Encoding, edge.At, edge.HTTP
	o.EdgeJSON = tokenMeterProjectionJSON(edge)
	o.EdgeRef = ""
	if len(edge.Refs) > 0 {
		o.EdgeRef = edge.Refs[0]
	}
	supplier, err := m.tokenMeterSupplier(ctx, o.ChannelID, o.CreatedAt)
	if err != nil {
		return tokenMeterDecision{}, err
	}
	o.Supplier = supplier
	s, err := m.tokenMeterSample(o)
	if err != nil {
		return tokenMeterDecision{}, err
	}
	// Older observations indexed only a subset of the recorded rates.
	// Bounded rule rechecks rebuild this key using the retained operands.
	o.PriceJSON = tokenMeterPriceCohort(s.Snapshot)
	if edge.Status != "linked" {
		s.Snapshot.Gaps = append(s.Snapshot.Gaps, "entry_"+edge.Status)
	} else if edge.Encoding != "identity" || edge.LengthState != "valid" || edge.Route != o.Route || edge.HTTP == nil || *edge.HTTP != 200 {
		s.Snapshot.Gaps = append(s.Snapshot.Gaps, "entry_comparability_limited")
		if edge.Route != o.Route {
			s.RequestBytes = nil
		}
	}
	forward := o.comparisonHorizon(now)
	peers, truncated, err := m.tokenMeterPeers(ctx, o, now, forward)
	if err != nil {
		return tokenMeterDecision{}, err
	}
	var scope, bucket, priorRecordVersion string
	cfg := metering.RuleConfig{AsOf: now, ForwardSeconds: forward, Truncated: truncated, MinInput: policy.MinInput, InputMultiple: policy.InputMultiple, MinHistorical: policy.MinHistorical}
	if s.RequestBytes != nil && *s.RequestBytes > 0 && o.UserID > 0 && o.Stream != nil {
		scope = tokenMeterProjectionHash([]any{policy.Fingerprint, o.SourceEpoch, o.UserID, o.ChannelID, o.Model, o.MappedModel, o.GroupName, o.Protocol, o.Route, o.Stream, o.ConfigVersion, o.EdgeEncoding, o.Subject, o.PriceJSON, s.Snapshot.Semantic})
		bucket = tokenMeterProjectionHash([]any{scope, *s.RequestBytes / 64})
		low, high := metering.ReferenceSizeRange(*s.RequestBytes, false)
		var hits []struct {
			PublishedAt      int64
			ReferenceVersion string
		}
		if err := m.tokenMeterStore().WithContext(ctx).Model(&TokenMeterFinding{}).Select("published_at,reference_version").Where("source_epoch=? AND channel_id=? AND model=? AND correlation_scope=? AND current=1 AND risk=1 AND occurred_at BETWEEN ? AND ? AND log_id<>? AND json_extract(evidence_json,'$.entry.request_length') BETWEEN ? AND ?", o.SourceEpoch, o.ChannelID, o.Model, scope, o.CreatedAt-900, o.CreatedAt, o.LogID, low, high).Order("published_at,log_id").Limit(3).Scan(&hits).Error; err != nil {
			return tokenMeterDecision{}, err
		}
		if len(hits) >= 3 {
			// A batch can first publish both a valid control set and its
			// first incident in the same second. Only accept that tied
			// version if the incident explicitly cites it.
			var cited []string
			for _, hit := range hits {
				if hit.PublishedAt == hits[0].PublishedAt && hit.ReferenceVersion != "" {
					cited = append(cited, hit.ReferenceVersion)
				}
			}
			cfg.PriorReference, priorRecordVersion, err = m.tokenMeterPriorReference(ctx, o, old, scope, *s.RequestBytes, now, forward, hits[0].PublishedAt, cited)
			if err != nil {
				return tokenMeterDecision{}, err
			}
		}
		cfg.ClusterHits = len(hits)
	}
	a := metering.Evaluate(s, peers, cfg)
	if a.Reference.OriginalVersion != "" && a.Reference.OriginalRecordVersion == "" && cfg.PriorReference != nil && cfg.PriorReference.Version == a.Reference.OriginalVersion {
		a.Reference.OriginalRecordVersion = priorRecordVersion
	}
	severity, level, rules := tokenMeterSeverity(a)
	o.Excluded = a.ExcludeFromReference
	o.AssessmentJSON = tokenMeterProjectionJSON(rules)
	o.scheduleNextTokenMeterCheck(edge, now, forward)
	o.CheckHash = tokenMeterProjectionHash([]any{policy.Fingerprint, o.InputHash, o.EdgeJSON, o.Supplier, a})
	baseHash := o.CheckHash
	vendor := tokenMeterBoundVendor(o)
	if vendor != nil {
		o.CheckHash = tokenMeterProjectionHash([]any{o.CheckHash, vendor})
	}
	peerChanged := (old.LinkStatus == "linked" || o.LinkStatus == "linked") &&
		(old.EdgeJSON != o.EdgeJSON || old.Excluded != o.Excluded || old.Supplier != o.Supplier || old.PriceJSON != o.PriceJSON || old.CheckedAt == 0)
	o.WakeReasons = 0
	d := tokenMeterDecision{o: o, before: old, peerChanged: peerChanged, unchanged: old.CheckedAt > 0 && old.CheckHash == o.CheckHash && old.PriceJSON == o.PriceJSON && old.AssessmentJSON == o.AssessmentJSON && old.EdgeJSON == o.EdgeJSON && old.Supplier == o.Supplier && old.Excluded == o.Excluded && old.LinkStatus == o.LinkStatus}
	if a.Reference.Count > 0 && a.Reference.Version != "" {
		d.ref = &TokenMeterReference{Version: tokenMeterProjectionHash([]string{bucket, a.Reference.Version}), BucketKey: bucket, CreatedAt: now, ExpiresAt: now + 30*86400, Frozen: a.Reference.Frozen, SamplesJSON: tokenMeterProjectionJSON(a.Reference)}
	}
	frozen := struct {
		RuleConfig tokenMeterRulePolicy      `json:"rule_config"`
		Usage      metering.Snapshot         `json:"usage"`
		Assessment metering.Assessment       `json:"assessment"`
		Entry      tokenMeterEntry           `json:"entry"`
		Identity   map[string]any            `json:"identity"`
		Vendor     *tokenMeterVendorEvidence `json:"vendor,omitempty"`
	}{policy, s.Snapshot, a, edge, map[string]any{"source_epoch": o.SourceEpoch, "log_id": o.LogID, "key_id": o.KeyID, "request_hmac": o.RequestHMAC, "previous_key_id": o.PreviousKeyID, "previous_request_hmac": o.PreviousHMAC, "channel_id": o.ChannelID, "mapped_model": o.MappedModel, "route": o.Route, "protocol": o.Protocol, "stream": o.Stream, "config_version": o.ConfigVersion, "occurred_at": o.CreatedAt, "arrived_at": o.ArrivedAt}, vendor}
	f := &TokenMeterFinding{SourceEpoch: o.SourceEpoch, LogID: o.LogID, Current: true, Risk: a.Risk, OccurredAt: o.CreatedAt, PublishedAt: now, UserID: o.UserID, ChannelID: o.ChannelID, Model: o.Model, GroupName: o.GroupName, Supplier: o.Supplier,
		EventKey: tokenMeterEventKey(o), CorrelationScope: scope, RuleVersion: tokenMeterRuleVersion, RulesJSON: tokenMeterProjectionJSON(a.Rules), ReferenceVersion: a.Reference.Version,
		Severity: severity, EvidenceGrade: level, EvidenceJSON: tokenMeterProjectionJSON(frozen), ActualQuota: o.Quota, FormulaDelta: a.DirectDifferenceQuota, EstimateLow: a.LossLowQuota, EstimateHigh: a.LossHighQuota,
		Subject: o.Subject, Unit: o.Unit, QuotaPerUnit: o.QuotaPerUnit, LossReason: a.LossReason, ResultHash: o.CheckHash}
	f.VendorBaseHash = baseHash
	if vendor != nil {
		f.VendorJSON = o.VendorJSON
	}
	d.f = f
	if d.ref != nil {
		f.ReferenceVersion = d.ref.Version
	}
	return d, nil
}

func persistTokenMeterDecision(tx *gorm.DB, d tokenMeterDecision) error {
	previous, err := tokenMeterPreviousFindings(tx, d.o.SourceEpoch, []int64{d.o.LogID})
	if err != nil {
		return err
	}
	return persistTokenMeterDecisionAgainst(tx, &d, previous[d.o.LogID])
}

func tokenMeterPreviousFindings(tx *gorm.DB, epoch string, ids []int64) (map[int64]*TokenMeterFinding, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	var findings []TokenMeterFinding
	err := tx.Select("source_epoch,log_id,revision,result_hash,event_key,channel_id,model,occurred_at,published_at,user_id,group_name,supplier,current,vendor_json,CASE WHEN vendor_json<>'' THEN evidence_json ELSE '' END AS evidence_json").
		Where("source_epoch=? AND log_id IN ? AND current=1", epoch, ids).Find(&findings).Error
	if err != nil {
		return nil, err
	}
	found := make(map[int64]*TokenMeterFinding, len(findings))
	for i := range findings {
		found[findings[i].LogID] = &findings[i]
	}
	return found, nil
}

func persistTokenMeterDecisionAgainst(tx *gorm.DB, d *tokenMeterDecision, previous *TokenMeterFinding) error {
	return (&tokenMeterTaskTiming{}).persistDecision(tx, d, previous)
}

func (s *tokenMeterTaskTiming) persistDecision(tx *gorm.DB, d *tokenMeterDecision, previous *TokenMeterFinding) error {
	o := d.o
	if previous != nil && previous.VendorJSON != "" {
		if err := tokenMeterInheritVendor(*previous, &o, d.f); err != nil {
			return err
		}
	}
	// Skip a superseded projection. Its source writer has already re-queued
	// the new input and owns its next evaluation.
	d.saved = false
	start := time.Now()
	q := tx.Model(&TokenMeterObservation{}).Where("source_epoch=? AND log_id=? AND input_hash=? AND COALESCE(vendor_json,'')=? AND work_version=?", o.SourceEpoch, o.LogID, o.InputHash, d.o.VendorJSON, d.before.WorkVersion)
	// The input and work-version guard protects the full pre-decision row.
	// Explicit column selection preserves zero values without rewriting evidence.
	q = q.Select(tokenMeterDecisionColumns(&d.before, &o)).Updates(&o)
	// Includes SQLite's index and trigger programs for this UPDATE.
	elapsed := tokenMeterMicros(time.Since(start))
	s.ObservationUS += elapsed
	s.SlowestRowUS = max(s.SlowestRowUS, elapsed)
	if q.Error != nil || q.RowsAffected == 0 {
		return q.Error
	}
	d.saved = true
	if d.ref != nil {
		start = time.Now()
		err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(d.ref).Error
		s.ReferenceUS += tokenMeterMicros(time.Since(start))
		if err != nil {
			return err
		}
	}
	f := d.f
	if previous == nil {
		if !f.Risk && tokenMeterBoundVendor(o) == nil {
			return nil
		}
		f.Revision = 1
	} else {
		if previous.ResultHash == f.ResultHash {
			return nil
		}
		f.Revision = previous.Revision + 1
	}
	start = time.Now()
	defer func() { s.RevisionUS += tokenMeterMicros(time.Since(start)) }()
	if previous != nil {
		if err := tx.Model(&TokenMeterFinding{}).Where("source_epoch=? AND log_id=? AND current=1", o.SourceEpoch, o.LogID).Update("current", false).Error; err != nil {
			return err
		}
	}
	if err := tx.Create(f).Error; err != nil {
		return err
	}
	if previous != nil && previous.EventKey != f.EventKey {
		if err := markTokenMeterEvent(tx, *previous); err != nil {
			return err
		}
	}
	return markTokenMeterEvent(tx, *f)
}

// Read short disjoint ranges from the due indexes. A long sequence of old
// rechecks must not starve new or repaired facts. A backlog of first checks
// must not starve revisions, corrections or ordinary FIFO work either.
func (m *Monitor) tokenMeterDueObservations(ctx context.Context, epoch string, now int64, budget int) ([]TokenMeterObservation, error) {
	// Round up at small writer sizes. At 4/8 decisions integer truncation
	// otherwise leaves only 1/2 first checks and the tail can consume all
	// of them. Keep an old first check, recent work and FIFO revisits.
	firstQuota := max(1, (budget*3+7)/8)
	recentQuota := max(1, budget/8)
	db := m.tokenMeterStore().WithContext(ctx)
	var rows []TokenMeterObservation
	var ids []int64
	take := func(q *gorm.DB, order string, limit int) error {
		if limit <= 0 {
			return nil
		}
		if len(ids) > 0 {
			q = q.Where("o.log_id NOT IN ?", ids)
		}
		var batch []TokenMeterObservation
		if err := q.Order(order).Limit(limit).Find(&batch).Error; err != nil {
			return err
		}
		for _, o := range batch {
			ids = append(ids, o.LogID)
		}
		rows = append(rows, batch...)
		return nil
	}
	first := func() *gorm.DB {
		return db.Table("token_meter_observations AS o INDEXED BY idx_tm_first_due").Select("o.*").
			Where("o.source_epoch=? AND o.next_check_at<=? AND "+tokenMeterUnassessedObservationSQL, epoch, now).
			Where("NOT EXISTS (SELECT 1 FROM token_meter_findings f WHERE f.source_epoch=o.source_epoch AND f.log_id=o.log_id AND f.current=1)")
	}
	const byTime = "o.created_at,o.log_id"
	// An old continuous cursor may itself cover millions of first checks.
	// Reserve a recent slice before selecting the oldest covered entries.
	if err := take(first().Where("o.created_at>=?", now-tokenMeterRepairLookback-300), byTime, max(1, firstQuota*2/3)); err != nil {
		return nil, err
	}
	if err := take(first().Where("o.created_at>=(SELECT coverage_from FROM token_meter_states WHERE source_epoch=? AND task='ingest')", epoch), byTime, firstQuota-len(rows)); err != nil {
		return nil, err
	}
	// Late first assessments can immediately create a due recheck. When
	// both queues are deep, reserve at least half a batch for rechecks.
	// Unused shares flow back into the ordinary FIFO at the end.
	if err := take(first(), byTime, firstQuota-len(rows)); err != nil {
		return nil, err
	}
	const fifo = "o.next_check_at,o.created_at,o.log_id"
	due := func(index string) *gorm.DB {
		return db.Table("token_meter_observations AS o INDEXED BY "+index).Select("o.*").Where("o.source_epoch=? AND o.next_check_at<=?", epoch, now)
	}
	firstPicked := len(rows)
	recentLimit := min(recentQuota, budget-firstPicked)
	if recentLimit > 0 {
		// The timer slice is independent of first-check demand. Base its
		// end on actual picks so unused first slots go back to FIFO.
		recent := func() *gorm.DB {
			// A historical first decision also produces a timer at now+1.
			// Those timers already have the old FIFO share. Otherwise a
			// restart flood can occupy every new comparison slot.
			return due("idx_tm_recheck_due").Where("o.next_check_at>? AND o.created_at>=? AND NOT "+tokenMeterUnassessedObservationSQL, now-90, now-tokenMeterRepairLookback-300)
		}
		// A later phase can share its due second with a new five-minute
		// recheck. Reserve half the places, using due order for a single slot.
		if err := take(recent().Where("o.next_phase>=2"), fifo, recentLimit/2); err != nil {
			return nil, err
		}
		if err := take(recent(), fifo, recentLimit-(len(rows)-firstPicked)); err != nil {
			return nil, err
		}
	}
	// Only a full first-check slice can still hide older rechecks behind
	// more first checks. Otherwise go straight to the shared due order,
	// including priority wakes, using every remaining place.
	if firstPicked == firstQuota {
		if err := take(due("idx_tm_recheck_due").Where("NOT "+tokenMeterUnassessedObservationSQL), fifo, budget-recentQuota-len(rows)); err != nil {
			return nil, err
		}
	}
	if err := take(due("idx_tm_epoch_due_order"), fifo, budget-len(rows)); err != nil {
		return nil, err
	}
	return rows, nil
}

// retainedTokenMeterEntries rebuilds each row's entry from retained operands,
// marked source_failed, for use when the live entry read failed.
func (m *Monitor) retainedTokenMeterEntries(rows []TokenMeterObservation) (map[int64]tokenMeterEntry, error) {
	entries := make(map[int64]tokenMeterEntry, len(rows))
	for _, o := range rows {
		e, err := o.retainedTokenMeterEntry("source_failed", nginxEvidenceMode(m.cfg.NginxEvidenceMode))
		if err != nil {
			return nil, err
		}
		entries[o.LogID] = e
	}
	return entries, nil
}

// decideTokenMeterBatch decides every due observation. firstTimes records the
// decision time of never-assessed rows; a failed entry read retries within 60s.
func (m *Monitor) decideTokenMeterBatch(ctx context.Context, rows []TokenMeterObservation, entries map[int64]tokenMeterEntry, now int64, policy tokenMeterRulePolicy, retryEntryRead bool) ([]tokenMeterDecision, []int64, map[int64]int64, error) {
	decisions := make([]tokenMeterDecision, 0, len(rows))
	ids := make([]int64, 0, len(rows))
	firstTimes := make(map[int64]int64, len(rows))
	for _, o := range rows {
		started := time.Now()
		d, err := m.decideTokenMeterWithPolicy(ctx, o, entries[o.LogID], now, policy)
		if o.FirstCheckedAt == 0 && o.CheckedAt == 0 && o.CheckHash == "" {
			firstTimes[o.LogID] = tokenMeterMicros(time.Since(started))
		}
		if err != nil {
			return nil, nil, nil, err
		}
		edge := entries[o.LogID]
		// A successful late-only lookup is terminal for this ticket. Keep
		// the ordinary phase timers and the guarded input/version commit.
		if edge.needsEntryRetry(o, retryEntryRead) {
			d.o.NextCheckAt = min(d.o.NextCheckAt, now+60)
			if now > o.CreatedAt+tokenEntryLifetime {
				d.o.NextCheckAt = now + 60
			}
			d.o.WakeReasons = o.WakeReasons | tokenWakeReadRetry
			if o.tokenEntryTimely() {
				d.o.WakeReasons |= tokenWakeBeforeExpiry
			}
			if o.NextCheckAt == tokenMeterRuleDue {
				d.o.WakeReasons |= tokenWakeRule
			}
		}
		decisions = append(decisions, d)
		ids = append(ids, o.LogID)
	}
	return decisions, ids, firstTimes, nil
}

// Keep this predicate identical to the partial index, including the two
// reserved next_check_at values for peer changes and rule changes.
const tokenMeterPendingAssessmentSQL = tokenPendingReviewSQL

// The report index has the same leading keys. On a split store it can be
// created last and win the planner tie, walking the entire evaluated history.
const tokenMeterFirstPendingSQL = "SELECT created_at FROM token_meter_observations INDEXED BY idx_tm_pending_through WHERE source_epoch=? AND (" +
	tokenMeterPendingAssessmentSQL + ") AND created_at>=? AND created_at<? ORDER BY created_at,log_id LIMIT 1"

// advanceTokenMeterAssessThrough moves the assess watermark to the earliest
// point not yet proven: the first unassessed observation, any pending peer
// window, and — while rules are pending — the ingest coverage start.
func advanceTokenMeterAssessThrough(tx *gorm.DB, epoch string, rulesPending bool) error {
	var ingest []TokenMeterState
	if err := tx.Where("source_epoch=? AND task='ingest'", epoch).Limit(1).Find(&ingest).Error; err != nil {
		return err
	}
	if len(ingest) == 0 {
		return nil
	}
	end, err := tokenPendingThrough(tx, epoch, ingest[0].CoverageFrom, ingest[0].Through)
	if err != nil {
		return err
	}
	var watermark int64
	if err := tx.Model(&TokenMeterState{}).Select("COALESCE(MIN(window_from),?)", end).Where("source_epoch=? AND task GLOB 'peer/*' AND window_to>=? AND window_from<?", epoch, ingest[0].CoverageFrom, end).Scan(&watermark).Error; err != nil {
		return err
	}
	end = min(end, max(ingest[0].CoverageFrom, watermark))
	if rulesPending {
		end = min(end, ingest[0].CoverageFrom)
	}
	return tx.Model(&TokenMeterState{}).Where("source_epoch=? AND task='assess'", epoch).Updates(map[string]any{"coverage_from": ingest[0].CoverageFrom, "through": end}).Error
}

func (s *tokenMeterTaskTiming) persistTokenMeterBatch(tx *gorm.DB, decisions []tokenMeterDecision, previous map[int64]*TokenMeterFinding) error {
	if used, err := s.updateOrdinary(tx, decisions, previous); used {
		return err
	}
	hasReference := false
	for i := range decisions {
		d := &decisions[i]
		d.saved = false
		hasReference = hasReference || d.ref != nil
		if err := s.persistDecision(tx, d, previous[d.o.LogID]); err != nil {
			return err
		}
	}
	if !hasReference {
		return nil
	}
	var n int64
	if err := tx.Model(&TokenMeterReference{}).Count(&n).Error; err != nil {
		return err
	}
	if n > tokenMeterReferenceLimit {
		return errTokenMeterCapacity
	}
	return nil
}

func (m *Monitor) assessTokenMeter(ctx context.Context, now time.Time) (processed int, resultErr error) {
	return m.assessTokenMeterLimit(ctx, now, 32)
}

func (m *Monitor) assessTokenMeterLimit(ctx context.Context, now time.Time, budget int) (processed int, resultErr error) {
	batchStarted := time.Now()
	epoch := strings.TrimSpace(m.cfg.UsageFactsHistorySourceEpoch)
	if epoch == "" {
		m.recordTokenMeterTiming("assess", tokenMeterTaskTiming{Failure: "source_unavailable"})
		return 0, errors.New("source epoch missing")
	}
	journalErr := m.wakeTokenMeterEntries(ctx, epoch, now)
	if err := journalErr; err != nil && ctx.Err() != nil {
		m.recordTokenMeterTiming("assess", tokenMeterTaskTiming{Failure: "entry_read"})
		return 0, err
	}
	claimStarted := time.Now()
	state, ok, err := m.claimTokenMeter(ctx, TokenMeterState{SourceEpoch: epoch, Task: "assess"})
	if err != nil {
		m.recordTokenMeterTiming("assess", tokenMeterTaskTiming{Failure: "local_claim", ClaimUS: tokenMeterMicros(time.Since(claimStarted)), FailureType: localWriteFailureType(err)})
	}
	if err != nil || !ok {
		return 0, err
	}
	committed := false
	failure := "assessment_failed"
	stage := "peer_changes"
	sample := tokenMeterTaskTiming{PageLimit: budget, ClaimUS: tokenMeterMicros(time.Since(claimStarted))}
	defer func() {
		if !committed {
			sample.Failure = failure
			if sample.FailureStage == "" {
				sample.FailureStage = stage
				sample.FailureType = localWriteFailureType(resultErr)
			}
			m.releaseTokenMeter(ctx, state, failure)
		}
		if !committed || sample.Rows > 0 {
			sample.AssessBatchUS = tokenMeterMicros(time.Since(batchStarted))
			m.recordTokenMeterTiming("assess", sample)
		}
	}()
	if err := m.advanceTokenMeterPeers(ctx, epoch, now.Unix()); err != nil {
		return 0, err
	}
	policy := m.tokenMeterRulePolicy(epoch)
	stage = "rule_changes"
	rulesPending, err := m.advanceTokenMeterRuleChanges(ctx, state, policy, now.Unix())
	if err != nil {
		return 0, err
	}
	stage = "due_read"
	readStarted := time.Now()
	rows, err := m.tokenMeterDueObservations(ctx, epoch, now.Unix(), budget)
	sample.DueReadUS = tokenMeterMicros(time.Since(readStarted))
	if err != nil {
		return 0, err
	}
	if len(rows) > 0 {
		if err := m.tokenMeterDiskRoom(); err != nil {
			failure = "capacity"
			sample.FailureStage, sample.FailureType = "disk_room", "disk_capacity"
			return 0, err
		}
	}
	sample.Rows = len(rows)
	stage = "entry_read"
	entryStarted := time.Now()
	entries, retryEntryRead, err := m.assessmentEntries(ctx, rows, now.Unix(), journalErr)
	sample.EntryUS = tokenMeterMicros(time.Since(entryStarted))
	if err != nil {
		return 0, err
	}
	stage = "compute"
	compute := time.Now()
	decisions, ids, firstTimes, err := m.decideTokenMeterBatch(ctx, rows, entries, now.Unix(), policy, retryEntryRead)
	sample.ComputeUS = tokenMeterMicros(time.Since(compute))
	if err != nil {
		return 0, err
	}
	sample.BackupPhase = m.tokenBackupPhase()
	sample.WALBefore = m.tokenWALSize()
	writeStarted := time.Now()
	writeStats, writeErr := m.tokenMeterLocalWriteWithStats(ctx, func(tx *gorm.DB) error {
		if m.tokenMeterRulePolicy(epoch).Fingerprint != policy.Fingerprint {
			return errWBConflict
		}
		sample.LocalStep = "lease"
		if err := tokenMeterCommit(tx, state, map[string]any{"last_success": now.Unix(), "error": ""}); err != nil {
			return err
		}
		// Read one consistent set after acquiring the write fence, also on
		// busy-retry. A reinserted observation may already have a finding.
		sample.LocalStep = "previous"
		previous, err := tokenMeterPreviousFindings(tx, epoch, ids)
		if err != nil {
			return err
		}
		sample.firstDecisions(firstTimes, previous)
		for i, d := range decisions {
			_, first := firstTimes[d.o.LogID]
			decisions[i].initial = first && previous[d.o.LogID] == nil
		}
		return sample.persistDecisions(tx, epoch, decisions, previous, now.Unix(), rulesPending)
	})
	sample.WriteUS = tokenMeterMicros(time.Since(writeStarted))
	sample.WALAfter = m.tokenWALSize()
	sample.writeResult(writeStats, len(decisions), writeErr)
	err = writeErr
	committed = err == nil
	if committed {
		m.recordTokenDecisions(decisions, now.Unix())
	}
	if err != nil {
		failure = "local_commit"
	}
	if errors.Is(err, errTokenMeterCapacity) {
		failure = "capacity"
	}
	return len(rows), err
}

// The caller has fenced the lease and read the previous revisions in this
// transaction. Keep the observations, peer corrections and watermark together.
func (s *tokenMeterTaskTiming) persistDecisions(tx *gorm.DB, epoch string, decisions []tokenMeterDecision, previous map[int64]*TokenMeterFinding, now int64, rulesPending bool) error {
	s.LocalStep = "decisions"
	start := time.Now()
	err := s.persistTokenMeterBatch(tx, decisions, previous)
	s.PersistUS += tokenMeterMicros(time.Since(start))
	if err != nil {
		return err
	}
	s.LocalStep = "peer_changes"
	for _, d := range decisions {
		if !d.saved || !d.peerChanged {
			continue
		}
		start = time.Now()
		err := queueTokenMeterPeerChange(tx, d.o, now)
		s.PeerUS += tokenMeterMicros(time.Since(start))
		if err != nil {
			return err
		}
	}
	s.LocalStep = "watermark"
	start = time.Now()
	err = advanceTokenMeterAssessThrough(tx, epoch, rulesPending)
	s.WatermarkUS += tokenMeterMicros(time.Since(start))
	if err == nil {
		s.LocalStep = ""
	}
	return err
}

func (m *Monitor) assessmentEntries(ctx context.Context, rows []TokenMeterObservation, now int64, journalErr error) (map[int64]tokenMeterEntry, bool, error) {
	entries, err := m.tokenMeterEntries(ctx, rows, now)
	if err != nil {
		// Independent format and price checks continue during an edge outage.
		entries, err = m.retainedTokenMeterEntries(rows)
		return entries, true, err
	}
	if journalErr == nil {
		for id, e := range entries {
			e.journal = true
			entries[id] = e
		}
	}
	return entries, false, nil
}

// Keep decisions with findings, supplier receipts or peer dependencies on
// the per-row path. Ordinary rows use one indexed UPDATE per projection shape
// so SQLite compiles all index and trigger programs only once per statement.
// RETURNING, not input order or batch length, identifies each successful fence.
func (s *tokenMeterTaskTiming) updateOrdinary(tx *gorm.DB, ds []tokenMeterDecision, prior map[int64]*TokenMeterFinding) (bool, error) {
	if len(ds) < 2 || len(ds) > 32 || len(prior) != 0 {
		return false, nil
	}
	var groups [2][]int
	epoch := ds[0].o.SourceEpoch
	index := make(map[int64]int, len(ds))
	for i := range ds {
		d := &ds[i]
		if d.o.SourceEpoch != epoch || d.ref != nil || d.peerChanged || d.f == nil || d.f.Risk || d.o.VendorJSON != "" || d.before.VendorJSON != "" {
			return false, nil
		}
		if _, exists := index[d.o.LogID]; exists {
			return false, nil
		}
		index[d.o.LogID] = i
		d.saved = false
		shape := 0
		if d.unchanged && d.o.CheckHash == d.before.CheckHash {
			shape = 1
		}
		groups[shape] = append(groups[shape], i)
	}
	for shape, ids := range groups {
		if len(ids) == 0 {
			continue
		}
		sql, args := tokenObservationUpdate(ds, ids, shape == 1)
		var saved []int64
		start := time.Now()
		err := tx.Raw(sql, args...).Scan(&saved).Error
		elapsed := tokenMeterMicros(time.Since(start))
		s.ObservationUS += elapsed
		s.BulkUpdateUS += elapsed
		if err != nil {
			return true, err
		}
		for _, id := range saved {
			i, ok := index[id]
			if !ok || ds[i].saved {
				return true, errWBConflict
			}
			ds[i].saved = true
		}
		s.BulkRows += len(saved)
	}
	return true, nil
}

func tokenObservationUpdate(ds []tokenMeterDecision, ids []int, schedule bool) (string, []any) {
	names := "id,digest,version,checked,due,phase,wake"
	sets := "checked_at=d.checked,next_check_at=d.due,next_phase=d.phase,wake_reasons=d.wake"
	width := 7
	if !schedule {
		names += ",supplier,price,link,edge_state,edge_bytes,encoding,edge_at,edge_status,edge_ref,edge_json,excluded,assessment,first_at,hash"
		sets += ",supplier=d.supplier,price_json=d.price,link_status=d.link,edge_state=d.edge_state,edge_bytes=d.edge_bytes,edge_encoding=d.encoding,edge_at=d.edge_at,edge_status=d.edge_status,edge_ref=d.edge_ref,edge_json=d.edge_json,excluded=d.excluded,assessment_json=d.assessment,first_checked_at=d.first_at,check_hash=d.hash,vendor_json=''"
		width += 14
	}
	args := make([]any, 0, len(ids)*width+1)
	for _, i := range ids {
		o := &ds[i].o
		args = append(args, o.LogID, o.InputHash, ds[i].before.WorkVersion, o.CheckedAt, o.NextCheckAt, o.NextPhase, o.WakeReasons)
		if !schedule {
			args = append(args, o.Supplier, o.PriceJSON, o.LinkStatus, o.EdgeState, o.EdgeBytes, o.EdgeEncoding, o.EdgeAt, o.EdgeStatus, o.EdgeRef, o.EdgeJSON, o.Excluded, o.AssessmentJSON, o.FirstCheckedAt, o.CheckHash)
		}
	}
	values := strings.Repeat("("+strings.Repeat("?,", width-1)+"?),", len(ids))
	query := "WITH d(" + names + ") AS (VALUES " + strings.TrimSuffix(values, ",") + ") UPDATE token_meter_observations AS o INDEXED BY sqlite_autoindex_token_meter_observations_1 SET " + sets +
		" FROM d WHERE o.source_epoch=? AND o.log_id=d.id AND o.input_hash=d.digest AND COALESCE(o.vendor_json,'')='' AND o.work_version=d.version RETURNING log_id"
	return query, append(args, ds[0].o.SourceEpoch)
}

// tokenMeterDecisionColumns lists the assessment columns that differ from the
// version-guarded stored row. Writing only those leaves exactly
// the row a full write would, but a routine recheck no longer rewrites the
// receipt index entries or re-evaluates triggers keyed on unchanged evidence.
// checked_at is always written so the guarded UPDATE proves the row matched.
func tokenMeterDecisionColumns(stored, o *TokenMeterObservation) []string {
	cols := []string{"checked_at"}
	add := func(changed bool, col string) {
		if changed {
			cols = append(cols, col)
		}
	}
	add(stored.Supplier != o.Supplier, "supplier")
	add(stored.PriceJSON != o.PriceJSON, "price_json")
	add(stored.LinkStatus != o.LinkStatus, "link_status")
	add(stored.EdgeState != o.EdgeState, "edge_state")
	add(!samePointerValue(stored.EdgeBytes, o.EdgeBytes), "edge_bytes")
	add(stored.EdgeEncoding != o.EdgeEncoding, "edge_encoding")
	add(!samePointerValue(stored.EdgeAt, o.EdgeAt), "edge_at")
	add(!samePointerValue(stored.EdgeStatus, o.EdgeStatus), "edge_status")
	add(stored.EdgeRef != o.EdgeRef, "edge_ref")
	add(stored.EdgeJSON != o.EdgeJSON, "edge_json")
	add(stored.Excluded != o.Excluded, "excluded")
	add(stored.AssessmentJSON != o.AssessmentJSON, "assessment_json")
	add(stored.FirstCheckedAt != o.FirstCheckedAt, "first_checked_at")
	add(stored.NextCheckAt != o.NextCheckAt, "next_check_at")
	add(stored.NextPhase != o.NextPhase, "next_phase")
	add(stored.WakeReasons != o.WakeReasons, "wake_reasons")
	add(stored.CheckHash != o.CheckHash, "check_hash")
	add(stored.VendorJSON != o.VendorJSON, "vendor_json")
	return cols
}

func samePointerValue[T comparable](a, b *T) bool {
	return (a == nil) == (b == nil) && (a == nil || *a == *b)
}
