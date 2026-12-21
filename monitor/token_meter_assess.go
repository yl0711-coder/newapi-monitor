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
	err := json.Unmarshal([]byte(o.UsageJSON), &s.Snapshot)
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
	o           TokenMeterObservation
	f           *TokenMeterFinding
	ref         *TokenMeterReference
	peerChanged bool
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

// scheduleNextTokenMeterCheck stamps this check and picks the next comparison
// phase (5 min, 10 min, 1 h). An unsettled entry is retried within 60s.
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
	var forward int64
	if o.FirstCheckedAt > 0 {
		switch elapsed := now - o.CreatedAt; {
		case elapsed >= 3600:
			forward = 3600
		case elapsed >= 600:
			forward = 600
		case elapsed >= 300:
			forward = 300
		}
	}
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
	d := tokenMeterDecision{o: o, peerChanged: peerChanged}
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
	return persistTokenMeterDecisionAgainst(tx, d, previous[d.o.LogID])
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

func persistTokenMeterDecisionAgainst(tx *gorm.DB, d tokenMeterDecision, previous *TokenMeterFinding) error {
	o := d.o
	if previous != nil && previous.VendorJSON != "" {
		if err := tokenMeterInheritVendor(*previous, &o, d.f); err != nil {
			return err
		}
	}
	// Skip a superseded projection. Its source writer has already re-queued
	// the new input and owns its next evaluation.
	guard := func() *gorm.DB {
		return tx.Model(&TokenMeterObservation{}).Where("source_epoch=? AND log_id=? AND input_hash=? AND COALESCE(vendor_json,'')=?", o.SourceEpoch, o.LogID, o.InputHash, d.o.VendorJSON)
	}
	var stored []TokenMeterObservation
	if err := guard().Select(tokenMeterDecisionAllColumns).Limit(1).Find(&stored).Error; err != nil || len(stored) == 0 {
		return err
	}
	q := guard().Select(tokenMeterDecisionColumns(&stored[0], &o)).Updates(&o)
	if q.Error != nil || q.RowsAffected == 0 {
		return q.Error
	}
	if d.ref != nil {
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(d.ref).Error; err != nil {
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

// Reserve part of each 32-row local batch for first decisions in the
// continuous coverage interval. Older repairs, revisions and scheduled
// rechecks retain at least eight ordinary FIFO slots under sustained arrivals.
func (m *Monitor) tokenMeterDueObservations(ctx context.Context, epoch string, now int64) ([]TokenMeterObservation, error) {
	db := m.tokenMeterStore().WithContext(ctx)
	var first []TokenMeterObservation
	err := db.Raw(`SELECT o.* FROM token_meter_states s CROSS JOIN token_meter_observations o INDEXED BY idx_tm_first_due
WHERE s.source_epoch=? AND s.task='ingest' AND o.source_epoch=s.source_epoch AND o.created_at>=s.coverage_from
AND `+tokenMeterUnassessedObservationSQL+` AND o.next_check_at<=?
AND NOT EXISTS(SELECT 1 FROM token_meter_findings f WHERE f.source_epoch=o.source_epoch AND f.log_id=o.log_id AND f.current=1)
ORDER BY o.created_at,o.log_id LIMIT 24`, epoch, now).Scan(&first).Error
	if err != nil {
		return nil, err
	}
	q := db.Where("source_epoch=? AND next_check_at<=?", epoch, now)
	if len(first) > 0 {
		ids := make([]int64, len(first))
		for i := range first {
			ids[i] = first[i].LogID
		}
		q = q.Where("log_id NOT IN ?", ids)
	}
	var other []TokenMeterObservation
	err = q.Order("next_check_at,created_at,log_id").Limit(32 - len(first)).Find(&other).Error
	return append(first, other...), err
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
		if retryEntryRead {
			d.o.NextCheckAt = min(d.o.NextCheckAt, now+60)
		}
		decisions = append(decisions, d)
		ids = append(ids, o.LogID)
	}
	return decisions, ids, firstTimes, nil
}

// Keep this predicate identical to the partial index, including the two
// reserved next_check_at values for peer changes and rule changes.
const tokenMeterPendingAssessmentSQL = "checked_at=0 OR next_check_at IN (1,2)"

// The report index has the same leading keys. On a split store it can be
// created last and win the planner tie, walking the entire evaluated history.
const tokenMeterFirstPendingSQL = "SELECT created_at FROM token_meter_observations INDEXED BY idx_tm_assess_pending WHERE source_epoch=? AND (" +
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
	end := ingest[0].Through
	var first []int64
	if err := tx.Raw(tokenMeterFirstPendingSQL, epoch, ingest[0].CoverageFrom, end).Scan(&first).Error; err != nil {
		return err
	}
	if len(first) > 0 {
		end = first[0]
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

func (m *Monitor) assessTokenMeter(ctx context.Context, now time.Time) (int, error) {
	batchStarted := time.Now()
	epoch := strings.TrimSpace(m.cfg.UsageFactsHistorySourceEpoch)
	if epoch == "" {
		m.recordTokenMeterTiming("assess", tokenMeterTaskTiming{Failure: "source_unavailable"})
		return 0, errors.New("source epoch missing")
	}
	if err := m.wakeTokenMeterEntries(ctx, epoch, now); err != nil && ctx.Err() != nil {
		m.recordTokenMeterTiming("assess", tokenMeterTaskTiming{Failure: "entry_read"})
		return 0, err
	}
	state, ok, err := m.claimTokenMeter(ctx, TokenMeterState{SourceEpoch: epoch, Task: "assess"})
	if err != nil {
		m.recordTokenMeterTiming("assess", tokenMeterTaskTiming{Failure: "local_claim"})
	}
	if err != nil || !ok {
		return 0, err
	}
	committed := false
	failure := "assessment_failed"
	var sample tokenMeterTaskTiming
	defer func() {
		if !committed {
			sample.Failure = failure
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
	rulesPending, err := m.advanceTokenMeterRuleChanges(ctx, state, policy, now.Unix())
	if err != nil {
		return 0, err
	}
	rows, err := m.tokenMeterDueObservations(ctx, epoch, now.Unix())
	if err != nil {
		return 0, err
	}
	if len(rows) > 0 {
		if err := m.tokenMeterDiskRoom(); err != nil {
			failure = "capacity"
			return 0, err
		}
	}
	sample.Rows = len(rows)
	entryStarted := time.Now()
	entries, err := m.tokenMeterEntries(ctx, rows, now.Unix())
	sample.EntryUS = tokenMeterMicros(time.Since(entryStarted))
	retryEntryRead := err != nil
	if err != nil {
		// Independent format and price checks can run during an edge outage.
		if entries, err = m.retainedTokenMeterEntries(rows); err != nil {
			return 0, err
		}
	}
	decisions, ids, firstTimes, err := m.decideTokenMeterBatch(ctx, rows, entries, now.Unix(), policy, retryEntryRead)
	if err != nil {
		return 0, err
	}
	writeStarted := time.Now()
	err = m.tokenMeterLocalWrite(ctx, func(tx *gorm.DB) error {
		if err := tokenMeterCommit(tx, state, map[string]any{"last_success": now.Unix(), "error": ""}); err != nil {
			return err
		}
		// Read one consistent set after acquiring the write fence, also on
		// busy-retry. A reinserted observation may already have a finding.
		previous, err := tokenMeterPreviousFindings(tx, epoch, ids)
		if err != nil {
			return err
		}
		sample.FirstAssessRows, sample.FirstAssessUS = 0, 0
		for id, elapsed := range firstTimes {
			if previous[id] == nil {
				sample.FirstAssessRows++
				sample.FirstAssessUS += elapsed
			}
		}
		hasReference := false
		for _, d := range decisions {
			hasReference = hasReference || d.ref != nil
			if err := persistTokenMeterDecisionAgainst(tx, d, previous[d.o.LogID]); err != nil {
				return err
			}
		}
		if hasReference {
			var n int64
			if err := tx.Model(&TokenMeterReference{}).Count(&n).Error; err != nil {
				return err
			}
			if n > tokenMeterReferenceLimit {
				return errTokenMeterCapacity
			}
		}
		for _, d := range decisions {
			if !d.peerChanged {
				continue
			}
			err := queueTokenMeterPeerChange(tx, d.o, now.Unix())
			if err != nil {
				return err
			}
		}
		return advanceTokenMeterAssessThrough(tx, epoch, rulesPending)
	})
	sample.WriteUS = tokenMeterMicros(time.Since(writeStarted))
	committed = err == nil
	if err != nil {
		failure = "local_commit"
	}
	if errors.Is(err, errTokenMeterCapacity) {
		failure = "capacity"
	}
	return len(rows), err
}

var tokenMeterDecisionAllColumns = []string{"supplier", "price_json", "link_status", "edge_state", "edge_bytes", "edge_encoding", "edge_at", "edge_status", "edge_ref", "edge_json", "excluded", "assessment_json", "first_checked_at", "checked_at", "next_check_at", "next_phase", "check_hash", "vendor_json"}

// tokenMeterDecisionColumns lists the assessment columns that differ from the
// stored row read in the same transaction. Writing only those leaves exactly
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
	add(stored.CheckHash != o.CheckHash, "check_hash")
	add(stored.VendorJSON != o.VendorJSON, "vendor_json")
	return cols
}

func samePointerValue[T comparable](a, b *T) bool {
	return (a == nil) == (b == nil) && (a == nil || *a == *b)
}
