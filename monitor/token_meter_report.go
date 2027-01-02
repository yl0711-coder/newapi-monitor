package monitor

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

const tokenMeterSummaryLimit = 5000
const tokenActual = "observed_consumption_not_loss"
const tokenDirect = "historical_formula_v1"
const tokenEstimate = "input_upper_reference_v1"
const tokenContemporaryEstimate = "contemporary_scaled_cache_v1"
const tokenHistoricalEstimate = "historical_scaled_cache_v1"

func tokenMeterKnownEstimate(method string) bool {
	return method == tokenContemporaryEstimate || method == tokenHistoricalEstimate || method == tokenEstimate
}

type tokenMeterFilter struct {
	SourceEpoch    string      `json:"source_epoch"`
	From           int64       `json:"from"`
	To             int64       `json:"to"`
	AfterAt        int64       `json:"after_at"`
	AfterID        json.Number `json:"after_id"`
	Snapshot       string      `json:"snapshot"`
	Limit          int         `json:"limit"`
	NewestFirst    bool        `json:"newest_first"`
	FollowSeconds  int64       `json:"follow_seconds"`
	UserID         int64       `json:"user_id"`
	UserSet        bool        `json:"user_set"`
	ChannelID      int64       `json:"channel_id"`
	ChannelSet     bool        `json:"channel_set"`
	Group          string      `json:"group"`
	GroupSet       bool        `json:"group_set"`
	Model          string      `json:"model"`
	ModelSet       bool        `json:"model_set"`
	Event          string      `json:"event_key"`
	Status         string      `json:"status"`
	Rule           string      `json:"rule"`
	Evidence       string      `json:"evidence_level"`
	Method         string      `json:"method"`
	EstimateMethod string      `json:"estimate_method"`
	Subject        string      `json:"subject"`
	Unit           string      `json:"unit"`
	QuotaPerUnit   string      `json:"quota_per_unit"`
	Unavailable    bool        `json:"unavailable"`
}

func (q tokenMeterFilter) findingsOnly() bool {
	return q.Status == "candidate" || q.Method != "" || q.Event != ""
}

var tokenMeterRuleNames = map[string]string{"usage_format": "usage_format", "input_amplification": "input_inflation", "cache_structure": "cache_structure", "price_difference": "historical_price_difference", "data_gap": "telemetry_gap"}

type tokenMeterRuleView struct {
	Code   string `json:"code"`
	Status string `json:"status"`
	Level  string `json:"level"`
	Reason string `json:"reason"`
}
type tokenMeterResultRow struct {
	PageUsage                                                                string `json:"-"`
	LogID, OccurredAt, Revision, PublishedAt, UserID, ChannelID, Checked     int64
	Model, GroupName, Supplier, Status, ResultHash, RulesJSON, EvidenceGrade string
	Risk                                                                     bool
	ActualQuota, FormulaDelta, EstimateLow, EstimateHigh, QuotaPerUnit       *int64
	Subject, Unit, LossReason                                                string
	LossMethod                                                               string
	Total, Input, Output, CacheRead, CacheWrite, Bytes                       *int64
	ReferenceHigh, ReferenceCount                                            *int64
	Route, LinkState, RequestRef, Parser                                     string
	FrozenRuleVersion, FrozenPolicy                                          string
	RetainedObservation                                                      bool
	RecheckAt                                                                int64
}

// A correction can clear checked_at while leaving the previous assessment
// intact. Older observations may have only the last check or its digest.
const tokenMeterUnassessedObservationSQL = "(COALESCE(o.first_checked_at,0)=0 AND COALESCE(o.checked_at,0)=0 AND COALESCE(o.check_hash,'')='')"
const tokenMeterRecheckAtSQL = "CASE WHEN o.log_id IS NULL THEN 0 WHEN COALESCE(o.checked_at,0)=0 THEN 1 ELSE COALESCE(o.next_check_at,0) END"
const tokenMeterRuleArraySQL = `CASE WHEN revision>0 THEN CASE WHEN json_valid(raw_rules) THEN raw_rules ELSE '[]' END
 ELSE (SELECT json_group_array(json_object('code',key,'status',value)) FROM json_each(CASE WHEN json_valid(raw_rules) THEN raw_rules ELSE '{}' END)) END`
const tokenMeterClassifySQL = `CASE WHEN checked=0 THEN 'pending' WHEN risk=1 THEN 'candidate' WHEN json_array_length(rules_json)=0 OR EXISTS
 (SELECT 1 FROM json_each(rules_json) j WHERE j.value->>'status'='unavailable' OR (j.value->>'code'='data_gap' AND j.value->>'status'='hit')) THEN 'insufficient' ELSE 'not_hit' END`

// Project the report's four-state result alongside the exact row or revision
// read by the detail handler, including observations with no published finding.
func tokenMeterDetailProjection(inputs string) string {
	return "*, (SELECT " + tokenMeterClassifySQL + " FROM (SELECT checked, risk, " +
		tokenMeterRuleArraySQL + " AS rules_json FROM (SELECT " + inputs + "))) AS report_status"
}

const tokenMeterFindingRowsSQL = `SELECT f.log_id, f.occurred_at, f.revision, f.published_at, f.user_id, f.channel_id, f.model, f.group_name, f.supplier, f.event_key, f.risk, f.result_hash, f.rules_json AS raw_rules, f.evidence_grade, f.actual_quota, f.formula_delta, f.estimate_low, f.estimate_high, f.subject, f.unit, f.quota_per_unit, f.loss_reason, 1 AS checked, ` + tokenMeterRecheckAtSQL + ` AS recheck_at,
 CASE WHEN json_valid(f.evidence_json) THEN COALESCE(json_extract(f.evidence_json,'$.assessment.loss_method'),'') ELSE '' END AS loss_method,
 MAX(f.report_generation,COALESCE(o.report_generation,0)) AS generation
 FROM token_meter_findings f LEFT JOIN token_meter_observations o ON o.source_epoch=f.source_epoch AND o.log_id=f.log_id
 WHERE f.source_epoch=? AND f.current=1 AND f.occurred_at>=? AND f.occurred_at<?`
const tokenMeterObservationWindowSQL = "FROM token_meter_observations o WHERE o.source_epoch=? AND o.created_at>=? AND o.created_at<?"
const tokenMeterObservationRowsSQL = `SELECT o.log_id,o.created_at AS occurred_at,0 AS revision,o.checked_at AS published_at,o.user_id,o.channel_id,o.model,o.group_name,o.supplier,
 '' AS event_key,0 AS risk,o.check_hash AS result_hash,o.assessment_json AS raw_rules,'' AS evidence_grade,o.quota AS actual_quota,NULL AS formula_delta,
 NULL AS estimate_low,NULL AS estimate_high,o.subject,o.unit,o.quota_per_unit,'reference_unavailable' AS loss_reason,
 NOT ` + tokenMeterUnassessedObservationSQL + ` AS checked,` + tokenMeterRecheckAtSQL + ` AS recheck_at,'' AS loss_method,o.report_generation AS generation
 ` + tokenMeterObservationWindowSQL + ` AND NOT EXISTS
 (SELECT 1 FROM token_meter_findings f WHERE f.source_epoch=o.source_epoch AND f.log_id=o.log_id AND f.current=1)`
const tokenPopulationSQL = tokenMeterFindingRowsSQL + " UNION ALL " + tokenMeterObservationRowsSQL

type tokenMeterReportSource struct {
	rows string
	args []any
}

func tokenMeterObservationPageSource(q tokenMeterFilter, buckets []int64) tokenMeterReportSource {
	if len(buckets) == 0 {
		return tokenMeterReportSource{tokenMeterObservationRowsSQL, []any{q.SourceEpoch, q.From, q.To}}
	}
	first, last := slices.Min(buckets), slices.Max(buckets)
	if (last-first)/tokenMeterCountBucket+1 == int64(len(buckets)) {
		return tokenMeterReportSource{tokenMeterObservationRowsSQL, []any{q.SourceEpoch, max(q.From, first), min(q.To, last+tokenMeterCountBucket)}}
	}
	// Sparse rule matches can be days apart. Each distinct matching bucket
	// drives an indexed range read, including the original window's edges.
	window := `FROM json_each(?) b CROSS JOIN token_meter_observations o WHERE o.source_epoch=?
 AND o.created_at>=MAX(?,b.value) AND o.created_at<MIN(?,b.value+?)`
	return tokenMeterReportSource{strings.Replace(tokenMeterObservationRowsSQL, tokenMeterObservationWindowSQL, window, 1),
		[]any{tokenMeterProjectionJSON(buckets), q.SourceEpoch, q.From, q.To, tokenMeterCountBucket}}
}

func tokenMeterSQL(q tokenMeterFilter, observationSignatures []string, source string) (string, []any) {
	args := []any{q.SourceEpoch, q.From, q.To}
	if source == tokenPopulationSQL {
		args = append(args, q.SourceEpoch, q.From, q.To)
	}
	return tokenMeterFilterSQL(q, observationSignatures, source, args)
}

func tokenMeterRulePredicate(rule, evidence string) (string, []any) {
	var sql string
	var args []any
	if rule != "" {
		for code, name := range tokenMeterRuleNames {
			if rule == name {
				rule = code
				break
			}
		}
		sql += " AND EXISTS (SELECT 1 FROM json_each(rules_json) j WHERE j.value->>'code'=? AND j.value->>'status'='hit')"
		args = append(args, rule)
	}
	if evidence != "" {
		sql += " AND EXISTS (SELECT 1 FROM json_each(rules_json) j WHERE j.value->>'level'=? AND j.value->>'status'='hit')"
		args = append(args, evidence)
	}
	return sql, args
}

func tokenMeterFilterSQL(q tokenMeterFilter, observationSignatures []string, source string, args []any) (string, []any) {
	return tokenMeterSelectSQL(q, observationSignatures, source, args, "*")
}

// Keep the same predicates for counts, summaries and pages. A compound
// population can otherwise materialize the rule array and classify every
// individual row before the count query groups identical rule payloads.
func tokenMeterSelectSQL(q tokenMeterFilter, observationSignatures []string, source string, args []any, columns string) (string, []any) {
	sql := "WITH pop AS (" + source + ")"
	if columns == "*" || q.Rule != "" || q.Evidence != "" || (q.Status != "" && q.Status != "candidate" && q.Status != "pending") {
		sql += `, with_rules AS (SELECT *, ` + tokenMeterRuleArraySQL + ` AS rules_json FROM pop),
 results AS (SELECT *, ` + tokenMeterClassifySQL + ` AS status FROM with_rules)`
	} else {
		sql += ", results AS (SELECT * FROM pop)"
	}
	sql += " SELECT " + columns + " FROM results WHERE 1=1 "
	add := func(where string, v any) { sql += " AND " + where; args = append(args, v) }
	if q.UserSet || q.UserID != 0 {
		add("user_id=?", q.UserID)
	}
	if q.ChannelSet || q.ChannelID != 0 {
		add("channel_id=?", q.ChannelID)
	}
	if q.GroupSet || q.Group != "" {
		add("group_name=?", q.Group)
	}
	if q.ModelSet || q.Model != "" {
		add("model=?", q.Model)
	}
	if q.Event != "" {
		sql += ` AND (event_key=? OR (revision>0 AND EXISTS (SELECT 1 FROM token_meter_events e WHERE e.event_key=? AND e.source_epoch=? AND ((e.single_log_id>0 AND e.single_log_id=results.log_id) OR (e.single_log_id=0 AND e.channel_id=results.channel_id AND e.model=results.model)))))`
		args = append(args, q.Event, q.Event, q.SourceEpoch)
	}
	if q.Status == "candidate" {
		// Only findings can be candidates. This predicate lets SQLite skip
		// building a JSON rule list for every normal observation in the window.
		sql += " AND risk=1"
	} else if q.Status == "pending" {
		sql += " AND checked=0"
	} else if observationSignatures != nil && (q.Status == "insufficient" || q.Status == "not_hit") {
		// The count query already classified these exact saved rule maps in
		// this read transaction. Reuse its result to avoid repeatedly
		// decoding every nonmatching observation for a sparse status.
		sql += " AND ((revision>0 AND status=?)"
		args = append(args, q.Status)
		if len(observationSignatures) > 0 {
			sql += " OR (revision=0 AND checked>0 AND COALESCE(raw_rules,'') IN (?))"
			args = append(args, observationSignatures)
		}
		sql += ")"
	} else if q.Status != "" {
		add("status=?", q.Status)
	}
	rules, bind := tokenMeterRulePredicate(q.Rule, q.Evidence)
	sql += rules
	args = append(args, bind...)
	if q.Method != "" {
		col := map[string]string{tokenActual: "actual_quota", tokenDirect: "formula_delta", tokenEstimate: "estimate_low", tokenContemporaryEstimate: "estimate_low", tokenHistoricalEstimate: "estimate_low"}[q.Method]
		if col == "" {
			return sql + " AND 0", args
		}
		sql += " AND risk=1"
		supported := col + " IS NOT NULL AND quota_per_unit>0 AND subject NOT IN ('','unknown') AND unit NOT IN ('','unknown')"
		if tokenMeterKnownEstimate(q.Method) {
			supported += " AND estimate_high IS NOT NULL AND loss_method IN ('" + tokenEstimate + "','" + tokenContemporaryEstimate + "','" + tokenHistoricalEstimate + "')"
			if q.Method != tokenEstimate {
				add("loss_method=?", q.Method)
			} else if q.EstimateMethod != "" {
				add("loss_method=?", q.EstimateMethod)
			}
		}
		if q.Unavailable {
			sql += " AND NOT COALESCE((" + supported + "),0)"
		} else {
			sql += " AND " + supported
		}
	}
	if q.Unit != "" {
		add("unit=?", q.Unit)
	}
	if q.Subject != "" {
		add("subject=?", q.Subject)
	}
	if q.QuotaPerUnit != "" {
		add("quota_per_unit=?", q.QuotaPerUnit)
	}
	return sql, args
}

type tokenSum struct {
	Count                 int
	Low, High             big.Int
	Unit, Subject, Method string
	Scale                 int64
}
type tokenDim struct {
	Kind       string `json:"kind"`
	Key        string `json:"key"`
	Requests   int    `json:"requests"`
	Candidates int    `json:"candidate_requests"`
}

func collectTokenMeterAmounts(rows []tokenMeterResultRow) (map[string]*tokenSum, map[string]int, map[string]int) {
	sums := map[string]*tokenSum{}
	missing := map[string]int{}
	calc := map[string]int{tokenDirect: 0, tokenEstimate: 0}
	for _, r := range rows {
		if !r.Risk {
			continue
		}
		for _, method := range []string{tokenActual, tokenDirect, tokenEstimate} {
			var lo, hi *int64
			switch method {
			case tokenActual:
				lo, hi = r.ActualQuota, r.ActualQuota
			case tokenDirect:
				lo, hi = r.FormulaDelta, r.FormulaDelta
			case tokenEstimate:
				lo, hi = r.EstimateLow, r.EstimateHigh
				if lo != nil && hi != nil && !tokenMeterKnownEstimate(r.LossMethod) {
					missing[tokenEstimate+":loss_method_unrecorded_or_unsupported"]++
					continue
				}
			}
			identified := r.QuotaPerUnit != nil && *r.QuotaPerUnit > 0 && r.Subject != "" && r.Subject != "unknown" && r.Unit != "" && r.Unit != "unknown"
			if lo == nil || hi == nil || !identified {
				reason := r.LossReason
				if !identified {
					reason = "historical_unit_or_subject_missing"
				}
				if reason == "" {
					reason = "unsupported_or_missing"
				}
				missing[method+":"+reason]++
				continue
			}
			calc[method]++
			if method == tokenEstimate {
				method = r.LossMethod
			}
			key := fmt.Sprintf("%s|%s|%s|%d", method, r.Subject, r.Unit, *r.QuotaPerUnit)
			s := sums[key]
			if s == nil {
				s = &tokenSum{Unit: r.Unit, Subject: r.Subject, Method: method, Scale: *r.QuotaPerUnit}
				sums[key] = s
			}
			s.Count++
			s.Low.Add(&s.Low, big.NewInt(*lo))
			s.High.Add(&s.High, big.NewInt(*hi))
		}
	}
	return sums, missing, calc
}

func tokenMeterAmounts(rows []tokenMeterResultRow) (gin.H, gin.H) {
	sums, missing, calc := collectTokenMeterAmounts(rows)
	out := gin.H{}
	for k, s := range sums {
		den := big.NewInt(s.Scale)
		family := s.Method
		if tokenMeterKnownEstimate(family) {
			family = tokenEstimate
		}
		out[k] = gin.H{"method_family": family, "count": s.Count, "method": s.Method, "unit": s.Unit, "subject": s.Subject, "quota_per_unit": den.String(), "quota": s.Low.String(), "quota_high": s.High.String(), "amount_fraction": new(big.Rat).SetFrac(&s.Low, den).RatString(), "amount_fraction_high": new(big.Rat).SetFrac(&s.High, den).RatString()}
	}
	return gin.H{"amounts": out, "unavailable_by_method_and_reason": missing}, gin.H{"calculable_candidates": calc}
}

func tokenMeterRuleViews(raw string) []gin.H {
	var rules []tokenMeterRuleView
	_ = json.Unmarshal([]byte(raw), &rules)
	out := make([]gin.H, 0, len(rules))
	for _, r := range rules {
		name := tokenMeterRuleNames[r.Code]
		if name == "" {
			continue
		}
		out = append(out, gin.H{"name": name, "eligible": r.Status != "unavailable", "hit": r.Status == "hit", "evidence_level": r.Level, "reason": r.Reason})
	}
	return out
}

type tokenMeterStatusTotals struct {
	Counts                map[string]int
	Rules                 map[string][2]int
	Total                 int
	UpdatePending         int
	SelectedObservations  int
	ObservationBuckets    []int64
	ObservationSignatures []string
	Generation            map[string]int64
}

func (r tokenMeterResultRow) updatePending(now int64) bool {
	return r.Checked > 0 && r.RecheckAt > 0 && r.RecheckAt <= now
}

// Count identical saved rule combinations first. Rule decoding then scales
// with distinct outcomes rather than the number of consumptions in a window.
func tokenMeterCountStatuses(tx *gorm.DB, q tokenMeterFilter, now int64, selectedStatus string) (tokenMeterStatusTotals, error) {
	t := tokenMeterStatusTotals{Counts: map[string]int{"pending": 0, "candidate": 0, "insufficient": 0, "not_hit": 0}, Rules: map[string][2]int{}, Generation: map[string]int64{}}
	for _, name := range tokenMeterRuleNames {
		t.Rules[name] = [2]int{}
	}
	source, bindings := tokenMeterCountPopulation(q, now)
	// Each compact group has one rule payload. Decode it after combining
	// the customer and channel dimensions that passed the filter.
	rules, bind := tokenMeterRulePredicate(q.Rule, q.Evidence)
	// Sparse status filters need the same bucket bounds as sparse rules.
	// Both the amount summary and the page can then skip nonmatching time ranges.
	matchBuckets := !q.findingsOnly() && selectedStatus != "candidate" && (q.Rule != "" || selectedStatus != "")
	var bucketColumn, bucketGroup string
	if matchBuckets {
		bucketColumn = ", occurred_at - occurred_at%" + strconv.Itoa(tokenMeterCountBucket) + " AS bucket"
		bucketGroup = ",bucket"
	}
	q.Rule, q.Evidence = "", ""
	sql, args := tokenMeterSelectSQL(q, nil, source, bindings, "revision,raw_rules,checked,risk,weight,recheck_at,generation,occurred_at")
	args = append(args, bind...)
	counts := `WITH compact AS (
 SELECT revision>0 AS revision, raw_rules, checked, risk, SUM(weight) AS n, SUM(CASE WHEN checked>0 AND recheck_at BETWEEN 1 AND ? THEN weight ELSE 0 END) AS updating,MAX(generation) AS generation` + bucketColumn + `
 FROM (` + sql + `) GROUP BY (revision>0),raw_rules,checked,risk` + bucketGroup + `
 ), rule_sets AS (SELECT *,` + tokenMeterRuleArraySQL + ` AS rules_json FROM compact),
 decoded AS MATERIALIZED (SELECT * FROM rule_sets WHERE 1=1` + rules + `)
 SELECT 'status' AS kind, ` + tokenMeterClassifySQL + ` AS name, SUM(n) AS n, SUM(updating) AS extra,MAX(generation) AS generation,
 SUM(CASE WHEN revision=0 THEN n ELSE 0 END) AS observations FROM decoded GROUP BY name
 UNION ALL SELECT 'rule', j.value->>'code' AS name, SUM(CASE WHEN j.value->>'status' IN ('clear','hit') THEN n ELSE 0 END), SUM(CASE WHEN j.value->>'status'='hit' THEN n ELSE 0 END),0,0
 FROM decoded JOIN json_each(rules_json) j WHERE checked>0 AND j.type='object' GROUP BY name`
	if matchBuckets {
		counts += " UNION ALL SELECT 'buckets',json_group_array(DISTINCT bucket),0,0,0,0 FROM decoded WHERE revision=0"
		if selectedStatus != "" {
			counts += " AND (" + tokenMeterClassifySQL + ")=?"
			args = append(args, selectedStatus)
		}
	}
	const signatureLimit = 64
	const signatureLength = 2048
	if selectedStatus == "insufficient" || selectedStatus == "not_hit" {
		t.ObservationSignatures = []string{}
		counts += ` UNION ALL SELECT 'signature',substr(raw_rules,1,?),length(raw_rules),0,0,0 FROM (
SELECT DISTINCT COALESCE(raw_rules,'') AS raw_rules FROM decoded WHERE revision=0 AND checked>0 AND (` + tokenMeterClassifySQL + `)=? LIMIT ?)`
		args = append(args, signatureLength, selectedStatus, signatureLimit+1)
	}
	var groups []struct {
		Kind, Name             string
		N, Extra, Observations int
		Generation             int64
	}
	err := tx.Raw(counts, append([]any{now}, args...)...).Scan(&groups).Error
	for _, g := range groups {
		if g.Kind == "status" {
			t.Generation[g.Name] = g.Generation
			t.Generation[""] = max(t.Generation[""], g.Generation)
			t.Counts[g.Name] = g.N
			if selectedStatus == "" || selectedStatus == g.Name {
				t.SelectedObservations += g.Observations
			}
			t.Total += g.N
			t.UpdatePending += g.Extra
		} else if g.Kind == "buckets" {
			if err := json.Unmarshal([]byte(g.Name), &t.ObservationBuckets); err != nil {
				return t, err
			}
		} else if g.Kind == "signature" {
			if len(t.ObservationSignatures) == signatureLimit || g.N > signatureLength {
				t.ObservationSignatures = nil // Use the full classifier on atypical rule maps.
			} else if t.ObservationSignatures != nil {
				t.ObservationSignatures = append(t.ObservationSignatures, g.Name)
			}
		} else if name := tokenMeterRuleNames[g.Name]; name != "" {
			t.Rules[name] = [2]int{g.N, g.Extra}
		}
	}
	return t, err
}

// tokenMeterReportCounts returns the status counts for the rule-coverage scope,
// the whole window and the navigation filters. Window progress belongs to the
// source and time interval. Navigation counts keep every active population
// filter except the result status. Rule coverage in the analysis panel keeps
// the account/channel/model scope even when a rule or outcome is selected.
func tokenMeterReportCounts(tx *gorm.DB, q tokenMeterFilter, now int64) (scoped, window, navigation tokenMeterStatusTotals, err error) {
	whole := tokenMeterFilter{SourceEpoch: q.SourceEpoch, From: q.From, To: q.To}
	allStatuses := q
	allStatuses.Status, allStatuses.Snapshot, allStatuses.AfterID = "", "", ""
	allStatuses.AfterAt, allStatuses.Limit, allStatuses.FollowSeconds, allStatuses.NewestFirst = 0, 0, 0, false
	scope := allStatuses
	scope.Rule, scope.Evidence, scope.Method, scope.EstimateMethod = "", "", "", ""
	scope.Subject, scope.Unit, scope.QuotaPerUnit, scope.Unavailable = "", "", "", false
	if scoped, err = tokenMeterCountStatuses(tx, scope, now, q.Status); err != nil {
		return
	}
	window = scoped
	if scope != whole {
		if window, err = tokenMeterCountStatuses(tx, whole, now, ""); err != nil {
			return
		}
	}
	navigation = scoped
	if allStatuses != scope {
		navigation, err = tokenMeterCountStatuses(tx, allStatuses, now, q.Status)
	}
	return
}

type tokenMeterReportSummaryInput struct {
	q                  tokenMeterFilter
	population         []tokenMeterResultRow
	source, assess     TokenMeterState
	ruleCoverage       tokenMeterRuleCoverage
	repairGaps         []tokenMeterRepairGap
	updatingReferences int64
	now                int64
	root, truncated    bool
	scoped, navigation tokenMeterStatusTotals
	selected           int
}

// tokenMeterReportSummary assembles the summary and analysis panels. A
// truncated population withholds every amount and dimension it cannot certify.
func tokenMeterReportSummary(in tokenMeterReportSummaryInput) (gin.H, gin.H) {
	q, source, a := in.q, in.source, in.assess
	summary, analysis := tokenMeterAmounts(in.population)
	sourceComplete := source.CoverageFrom > 0 && q.From >= source.CoverageFrom && q.To <= source.Through
	assessed := a.CoverageFrom > 0 && q.From >= a.CoverageFrom && q.To <= a.Through
	gaps := tokenMeterRuleGaps(in.ruleCoverage, len(in.repairGaps) > 0)
	if len(in.repairGaps) > 0 {
		summary["repair_gaps"] = in.repairGaps
	}
	if in.updatingReferences > 0 {
		gaps = append(gaps, "reference_changes_pending")
	}
	if !assessed {
		gaps = append(gaps, "detection_pending_or_stale")
	}
	if retainedFrom := in.now - tokenMeterObservationRetention; q.From < retainedFrom {
		gaps = append(gaps, "normal_fact_retention_limit")
		summary["ordinary_retained_from"] = retainedFrom
	}
	breakdown, dims := tokenMeterBreakdown(in.population, in.root)
	summary["source_complete"] = sourceComplete
	summary["repair_complete"] = len(in.repairGaps) == 0
	summary["pending_reference_changes"] = in.updatingReferences
	summary["unprocessed_requests"] = in.scoped.Counts["pending"]
	summary["insufficient_requests"] = in.scoped.Counts["insufficient"]
	summary["update_pending_requests"] = in.scoped.UpdatePending
	summary["status_count_unavailable"] = false
	summary["observed_results"] = in.navigation.Total
	summary["matched_results"] = in.selected
	summary["candidate_requests"] = 0
	if q.Status == "" || q.Status == "candidate" {
		summary["candidate_requests"] = in.navigation.Counts["candidate"]
	}
	summary["unique_candidate_dimensions"] = dims
	summary["truncated"] = in.truncated
	summary["gaps"] = gaps
	analysis["status_counts"] = in.navigation.Counts
	analysis["breakdown"] = breakdown
	analysis["rule_coverage"] = in.scoped.Rules
	if in.truncated {
		summary["unique_candidate_dimensions"] = nil
		analysis["calculable_candidates"] = nil
		summary["amounts"] = gin.H{}
		summary["unavailable_by_method_and_reason"] = gin.H{}
		analysis["breakdown"] = []tokenDim{}
	}
	return summary, analysis
}

// tokenMeterPageSources lists only the projections that contain selected rows.
func tokenMeterPageSources(q tokenMeterFilter, navigation tokenMeterStatusTotals, selected int) []tokenMeterReportSource {
	var sources []tokenMeterReportSource
	if selected > navigation.SelectedObservations {
		sources = append(sources, tokenMeterReportSource{tokenMeterFindingRowsSQL, []any{q.SourceEpoch, q.From, q.To}})
	}
	if navigation.SelectedObservations > 0 {
		sources = append(sources, tokenMeterObservationPageSource(q, navigation.ObservationBuckets))
	}
	return sources
}

// tokenMeterReadPopulation reads up to tokenMeterSummaryLimit+1 selected rows
// across every projection that holds them.
func tokenMeterReadPopulation(tx *gorm.DB, q tokenMeterFilter, signatures []string, sources []tokenMeterReportSource) ([]tokenMeterResultRow, error) {
	var rows []string
	var bounds []any
	for _, source := range sources {
		rows = append(rows, source.rows)
		bounds = append(bounds, source.args...)
	}
	// Only the page needs display columns. Keep every selected row for
	// the monetary and dimension summaries in this same read transaction.
	const columns = "occurred_at,user_id,channel_id,model,group_name,risk,actual_quota,formula_delta,estimate_low,estimate_high,subject,unit,quota_per_unit,loss_reason,loss_method"
	sql, args := tokenMeterSelectSQL(q, signatures, strings.Join(rows, " UNION ALL "), bounds, columns)
	var population []tokenMeterResultRow
	err := tx.Raw(sql+" LIMIT ?", append(args, tokenMeterSummaryLimit+1)...).Scan(&population).Error
	return population, err
}

// tokenMeterPageSQL builds one ordered page (q.Limit+1 rows) with its frozen
// or live display columns. The caller appends q.Limit+1 and the source epoch
// twice to the returned args. Each ordered index walk is limited before the
// projections merge; a compound population followed by a global sort would
// visit the full day.
func tokenMeterPageSQL(q tokenMeterFilter, signatures []string, sources []tokenMeterReportSource, hasAfter bool, after int64) (string, []any) {
	op, order := ">", " ASC"
	if q.NewestFirst {
		op, order = "<", " DESC"
	}
	ordered := " ORDER BY occurred_at" + order + ",log_id" + order + " LIMIT ?"
	var branches []string
	var pageArgs []any
	for _, source := range sources {
		branch, bind := tokenMeterFilterSQL(q, signatures, source.rows, source.args)
		if hasAfter {
			branch += " AND (occurred_at,log_id)" + op + "(?,?)"
			bind = append(bind, q.AfterAt, after)
		}
		branches = append(branches, "SELECT * FROM ("+branch+ordered+")")
		pageArgs = append(pageArgs, bind...)
		pageArgs = append(pageArgs, q.Limit+1)
	}
	pageSQL := "WITH requested_page AS (" + strings.Join(branches, " UNION ALL ") + ordered + ") SELECT p.*"
	pageSQL += ", f.rule_version AS frozen_rule_version, json_extract(NULLIF(f.evidence_json,''),'$.rule_config.policy_fingerprint') AS frozen_policy, EXISTS(SELECT 1 FROM token_meter_observations live WHERE live.source_epoch=f.source_epoch AND live.log_id=f.log_id) AS retained_observation"
	pageSQL += ",CASE WHEN p.revision>0 THEN json_extract(NULLIF(f.evidence_json,''),'$.usage') ELSE o.usage_json END AS page_usage"
	pageSQL += ",json_extract(NULLIF(f.evidence_json,''),'$.assessment.reference.high') AS reference_high,json_extract(NULLIF(f.evidence_json,''),'$.assessment.reference.count') AS reference_count,COALESCE(json_extract(NULLIF(f.evidence_json,''),'$.identity.request_hmac'),o.request_hmac,'') AS request_ref,COALESCE(json_extract(NULLIF(f.evidence_json,''),'$.entry.status'),o.link_status,'') AS link_state"
	pageSQL += ",CASE WHEN p.revision>0 THEN json_extract(NULLIF(f.evidence_json,''),'$.entry.request_length') ELSE o.edge_bytes END AS bytes FROM requested_page p LEFT JOIN token_meter_findings f ON p.revision>0 AND f.source_epoch=? AND f.log_id=p.log_id AND f.revision=p.revision LEFT JOIN token_meter_observations o ON p.revision=0 AND o.source_epoch=? AND o.log_id=p.log_id ORDER BY p.occurred_at" + order + ",p.log_id" + order
	return pageSQL, pageArgs
}

// tokenMeterRuleGaps lists the coverage gaps caused by repair windows and
// rule-policy rechecks, in display order.
func tokenMeterRuleGaps(coverage tokenMeterRuleCoverage, repairGap bool) []string {
	gaps := []string{}
	if repairGap {
		gaps = append(gaps, "historical_repair_gap")
	}
	if coverage.Pending != 0 {
		gaps = append(gaps, "rule_policy_recheck_pending")
	}
	if coverage.Frozen != 0 {
		gaps = append(gaps, "frozen_prior_policy_without_retained_observation")
	}
	if coverage.Unverified != 0 {
		gaps = append(gaps, "frozen_policy_unverified_without_retained_observation")
	}
	return gaps
}

// tokenMeterCurrentSelection returns the submitted revisions that are still
// current. The receipt keeps its original interval when today's list rolls
// over; only the submitted consumption keys need a current-revision check.
func tokenMeterCurrentSelection(tx *gorm.DB, epoch string, from, to int64, selection []tokenMeterSelection) ([]string, error) {
	keys := make([][]any, 0, len(selection))
	for _, selected := range selection {
		if id, valid := tokenMeterPositiveID(selected.LogID); valid && selected.Revision > 0 && selected.DecisionHash != "" {
			keys = append(keys, []any{id, selected.Revision, selected.DecisionHash})
		}
	}
	var ids []int64
	if len(keys) > 0 {
		err := tx.Model(&TokenMeterFinding{}).Where("source_epoch=? AND current=1 AND occurred_at>=? AND occurred_at<? AND (log_id,revision,result_hash) IN ?", epoch, from, to, keys).Pluck("log_id", &ids).Error
		if err != nil {
			return nil, err
		}
	}
	verified := make([]string, len(ids))
	for i, id := range ids {
		verified[i] = strconv.FormatInt(id, 10)
	}
	return verified, nil
}

// tokenMeterPageItem renders one list row and flags a frozen revision whose
// rule policy no longer matches the current one.
func (m *Monitor) tokenMeterPageItem(r tokenMeterResultRow, epoch string, root bool, now int64, policy tokenMeterRulePolicy) gin.H {
	item := m.tokenMeterViewItem(r, epoch, root)
	item["result"].(gin.H)["update_pending"] = r.updatePending(now)
	if r.Revision > 0 && (r.FrozenRuleVersion != policy.RuleVersion || r.FrozenPolicy != policy.Fingerprint) {
		reason := "frozen_policy_unverified_without_retained_observation"
		if (r.FrozenRuleVersion != "" && r.FrozenRuleVersion != policy.RuleVersion) || (r.FrozenPolicy != "" && r.FrozenPolicy != policy.Fingerprint) {
			reason = "frozen_prior_policy_without_retained_observation"
		}
		if r.RetainedObservation {
			reason = "rule_policy_recheck_pending"
		}
		result := item["result"].(gin.H)
		result["assessment_policy_status"] = reason
		result["source_complete"] = false
	}
	return item
}

// tokenMeterBreakdown aggregates the population by channel, customer (root
// only), group, model and hour, and counts unique candidate dimensions.
func tokenMeterBreakdown(population []tokenMeterResultRow, root bool) ([]tokenDim, map[string]int) {
	dim := map[string]*tokenDim{}
	type scopeKey struct{ kind, key string }
	unique := map[scopeKey]bool{}
	for _, r := range population {
		for kind, id := range map[string]string{"channel_id": strconv.FormatInt(r.ChannelID, 10), "user_id": strconv.FormatInt(r.UserID, 10), "group": r.GroupName, "model": r.Model, "hour": strconv.FormatInt(r.OccurredAt-r.OccurredAt%3600, 10)} {
			if r.Risk && id != "" && !(id == "0" && (kind == "user_id" || kind == "channel_id")) {
				unique[scopeKey{kind, id}] = true
			}
			if kind == "user_id" && !root {
				continue
			}
			k := kind + "\x00" + id
			d := dim[k]
			if d == nil {
				d = &tokenDim{Kind: kind, Key: id}
				dim[k] = d
			}
			d.Requests++
			if r.Risk {
				d.Candidates++
			}
		}
	}
	breakdown := make([]tokenDim, 0, len(dim))
	for _, d := range dim {
		breakdown = append(breakdown, *d)
	}
	sort.Slice(breakdown, func(i, j int) bool {
		if breakdown[i].Kind == breakdown[j].Kind {
			return breakdown[i].Key < breakdown[j].Key
		}
		return breakdown[i].Kind < breakdown[j].Kind
	})
	dims := map[string]int{"customers": 0, "channels": 0, "models": 0, "groups": 0}
	dimName := map[string]string{"user_id": "customers", "channel_id": "channels", "group": "groups", "model": "models"}
	for d := range unique {
		if k := dimName[d.kind]; k != "" {
			dims[k]++
		}
	}
	return breakdown, dims
}

type tokenMeterQueryRequest struct {
	tokenMeterFilter
	CheckSelection []tokenMeterSelection `json:"check_selection"`
	SelectionRange *struct {
		From int64 `json:"from"`
		To   int64 `json:"to"`
	} `json:"selection_range"`
}

// tokenMeterParsedQuery is a validated list request.
type tokenMeterParsedQuery struct {
	q                          tokenMeterFilter
	selection                  []tokenMeterSelection
	selectionFrom, selectionTo int64
	root, hasAfter             bool
	after                      int64
}

// parseTokenMeterQuery decodes and validates a list request. On failure it has
// already written the response and returns false.
func (m *Monitor) parseTokenMeterQuery(c *gin.Context) (tokenMeterParsedQuery, bool) {
	var request tokenMeterQueryRequest
	if !tokenMeterDecode(c, &request) {
		return tokenMeterParsedQuery{}, false
	}
	q := request.tokenMeterFilter
	if q.SourceEpoch == "" {
		q.SourceEpoch = m.cfg.UsageFactsHistorySourceEpoch
	}
	if q.From <= 0 || q.To <= q.From || q.To-q.From > tokenMeterWindow || q.ChannelID < 0 || q.UserID < 0 || q.Limit < 0 || q.Limit > 100 || len(q.SourceEpoch) > 96 || len(q.Model) > 256 || len(q.Group) > 128 {
		c.JSON(400, gin.H{"error": "时间或筛选范围无效"})
		return tokenMeterParsedQuery{}, false
	}
	if q.Limit == 0 {
		q.Limit = 50
	}
	p := tokenMeterParsedQuery{q: q, selection: request.CheckSelection, selectionFrom: q.From, selectionTo: q.To, root: c.GetInt("urole") >= roleRoot}
	if len(p.selection) > 0 && !p.root {
		c.JSON(403, gin.H{"error": "所选导出修订的复核需要超级管理员权限"})
		return tokenMeterParsedQuery{}, false
	}
	if len(p.selection) > 100 {
		c.JSON(400, gin.H{"error": "所选修订超过单包上限"})
		return tokenMeterParsedQuery{}, false
	}
	if bounds := request.SelectionRange; bounds != nil {
		if len(p.selection) == 0 || bounds.From <= 0 || bounds.To <= bounds.From || bounds.To-bounds.From > tokenMeterWindow {
			c.JSON(400, gin.H{"error": "所选修订的原始区间无效"})
			return tokenMeterParsedQuery{}, false
		}
		p.selectionFrom, p.selectionTo = bounds.From, bounds.To
	}
	if (q.UserID != 0 || q.UserSet) && !p.root {
		c.JSON(403, gin.H{"error": "客户精确筛选需要超级管理员权限"})
		return tokenMeterParsedQuery{}, false
	}
	p.after, p.hasAfter = tokenMeterPositiveID(q.AfterID)
	if (q.AfterAt != 0) != p.hasAfter || (p.hasAfter && q.Snapshot == "") {
		c.JSON(400, gin.H{"error": "请从第一页取得查询游标"})
		return tokenMeterParsedQuery{}, false
	}
	return p, true
}

// A reconciliation can change coverage without changing a single finding.
// Invalidate an old page key even when counts and generations did not move.
func tokenRepairSnapshot(tx *gorm.DB, q tokenMeterFilter, n int, generation int64, gaps []tokenMeterRepairGap) (string, error) {
	stamp, err := tokenMeterReportSnapshot(tx, q, n, generation)
	if err != nil || len(gaps) == 0 {
		return stamp, err
	}
	return tokenMeterProjectionHash([]any{stamp, gaps}), nil
}

func (m *Monitor) tokenMeterQuery(c *gin.Context) {
	parsed, ok := m.parseTokenMeterQuery(c)
	if !ok {
		return
	}
	q, root, after, hasAfter := parsed.q, parsed.root, parsed.after, parsed.hasAfter
	db, cancel, ok := m.tokenMeterReadDB(c)
	if !ok {
		return
	}
	defer cancel()
	started := time.Now()
	stageStart := started
	var timing []reportStageTiming
	mark := func(name string) {
		at := time.Now()
		timing = append(timing, reportStageTiming{name, at.Sub(stageStart)})
		stageStart = at
	}
	var report gin.H
	stale := false
	err := db.Transaction(func(tx *gorm.DB) error {
		states, err := tokenMeterStates(tx, q.SourceEpoch)
		if err != nil {
			return err
		}
		policy := m.tokenMeterRulePolicy(q.SourceEpoch)
		repairGaps, err := tokenMeterReportRepairGaps(tx, q.SourceEpoch, q.From, q.To)
		if err != nil {
			return err
		}
		ruleCoverage, err := tokenMeterRuleReadCoverage(tx, q.SourceEpoch, q.From, q.To, policy, states["rules"], 0)
		if err != nil {
			return err
		}
		if err = tokenReportThrough(tx, q.SourceEpoch, states, ruleCoverage); err != nil {
			return err
		}
		mark("watermarks")
		now := time.Now().Unix()
		scoped, window, navigation, err := tokenMeterReportCounts(tx, q, now)
		mark("counts")
		if err != nil {
			return err
		}
		selected := navigation.Total
		if q.Status != "" {
			selected = navigation.Counts[q.Status]
		}
		stamp, err := tokenRepairSnapshot(tx, q, selected, navigation.Generation[q.Status], repairGaps)
		mark("snapshot")
		if err != nil {
			return err
		}
		if hasAfter && stamp != q.Snapshot {
			stale = true
			return nil
		}
		// Counts and detail reads share this transaction and the same filters.
		// Search only the projections that contain selected rows.
		pageSources := tokenMeterPageSources(q, navigation, selected)
		truncated := selected > tokenMeterSummaryLimit
		var population []tokenMeterResultRow
		if !truncated && selected > 0 {
			population, err = tokenMeterReadPopulation(tx, q, navigation.ObservationSignatures, pageSources)
		}
		mark("summary")
		if err != nil {
			return err
		}
		var page []tokenMeterResultRow
		if selected > 0 {
			pageSQL, pageArgs := tokenMeterPageSQL(q, navigation.ObservationSignatures, pageSources, hasAfter, after)
			err = tx.Raw(pageSQL, append(pageArgs, q.Limit+1, q.SourceEpoch, q.SourceEpoch)...).Scan(&page).Error
		}
		mark("list")
		if err != nil {
			return err
		}
		more := len(page) > q.Limit
		page = page[:min(len(page), q.Limit)]
		items := make([]gin.H, 0, len(page))
		for _, r := range page {
			if err := r.readPageUsage(); err != nil {
				return err
			}
			items = append(items, m.tokenMeterPageItem(r, q.SourceEpoch, root, now, policy))
		}
		source, a := states["ingest"], states["assess"]
		var updatingReferences int64
		if err := tx.Model(&TokenMeterState{}).Where("source_epoch=? AND task GLOB 'peer/*' AND window_from<? AND window_to>=?", q.SourceEpoch, q.To, q.From).Count(&updatingReferences).Error; err != nil {
			return err
		}
		summary, analysis := tokenMeterReportSummary(tokenMeterReportSummaryInput{
			q: q, population: population, source: source, assess: a, ruleCoverage: ruleCoverage, repairGaps: repairGaps,
			updatingReferences: updatingReferences, now: now, root: root, scoped: scoped, navigation: navigation, selected: selected, truncated: truncated,
		})
		report = gin.H{"available": true, "snapshot": stamp, "items": items, "has_more": more, "range": gin.H{"source_epoch": q.SourceEpoch, "from": q.From, "to": q.To}, "summary": summary, "analysis": analysis, "generated_at": now, "source_complete_through": source.Through, "latest_progress": gin.H{"collected_through": source.Through, "live_cursor_at": states["live"].CursorAt, "repair_cursor_at": states["repair"].CursorAt, "detected_through": a.Through, "decision_committed_at": a.LastSuccess, "sample_count": window.Total, "states": window.Counts, "update_pending_requests": window.UpdatePending}}
		if len(parsed.selection) > 0 {
			verified, err := tokenMeterCurrentSelection(tx, q.SourceEpoch, parsed.selectionFrom, parsed.selectionTo, parsed.selection)
			if err != nil {
				return err
			}
			report["current_selection"] = verified
		}
		return nil
	})
	mark("assemble")
	writeReportServerTiming(c, time.Since(started), timing...)
	if err != nil {
		tokenMeterLocalError(c)
		return
	}
	if stale {
		c.JSON(http.StatusConflict, gin.H{"error": "已保存的判断发生修订，请刷新后继续翻页"})
		return
	}
	c.JSON(200, report)
}

func (m *Monitor) tokenMeterViewItem(r tokenMeterResultRow, epoch string, root bool) gin.H {
	name := "未知"
	if r.UserID > 0 {
		name = "客户 " + tokenMeterDigest(m.cfg.SessionSecret, "token-display", fmt.Sprint(r.UserID))[:12]
	}
	head := gin.H{"source_epoch": epoch, "created_at": r.OccurredAt, "log_id": tokenMeterID(r.LogID), "decision_hash": r.ResultHash, "revision": r.Revision, "channel_id": tokenMeterID(r.ChannelID), "model": r.Model, "user_group": r.GroupName}
	if root {
		head["user_id"] = tokenMeterID(r.UserID)
	}
	display := gin.H{"customer_name": name, "source_log_id": tokenMeterID(r.LogID), "channel_name": fmt.Sprintf("渠道 #%d", r.ChannelID), "upstream": r.Supplier, "upstream_source": "request_fact", "recorded_input_tokens": tokenMeterValue(r.Input), "input_tokens": tokenMeterValue(r.Total), "output_tokens": tokenMeterValue(r.Output), "cache_read_tokens": tokenMeterValue(r.CacheRead), "cache_write_tokens": tokenMeterValue(r.CacheWrite), "request_length_bytes": tokenMeterValue(r.Bytes), "recorded_quota": tokenMeterValue(r.ActualQuota), "assessment": gin.H{"formula_difference_quota": tokenMeterValue(r.FormulaDelta)}}
	display["request_path"], display["association_state"], display["parser_version"] = r.Route, r.LinkState, r.Parser
	display["association_reason"] = r.LinkState
	if len(r.RequestRef) == 64 {
		if _, err := hex.DecodeString(r.RequestRef); err == nil {
			display["request_id"] = "H-" + r.RequestRef[:16]
		}
	}
	if r.ReferenceHigh != nil && r.Total != nil {
		display["comparison_kind"] = "statistical_reference"
		display["reference_input_tokens"] = tokenMeterValue(r.ReferenceHigh)
		display["input_difference_tokens"] = new(big.Int).Sub(big.NewInt(*r.Total), big.NewInt(*r.ReferenceHigh)).String()
	}
	display["reference_samples"] = tokenMeterValue(r.ReferenceCount)
	result := gin.H{"local_source": true, "status": r.Status, "candidate": r.Risk, "rules": tokenMeterRuleViews(r.RulesJSON), "source_complete": r.Checked > 0, "actual_quota": tokenMeterValue(r.ActualQuota), "formula_difference_quota": tokenMeterValue(r.FormulaDelta), "estimate_low_quota": tokenMeterValue(r.EstimateLow), "estimate_high_quota": tokenMeterValue(r.EstimateHigh)}
	return gin.H{"request": head, "result": result, "display": display}
}

func tokenReportThrough(tx *gorm.DB, epoch string, states map[string]TokenMeterState, coverage tokenMeterRuleCoverage) error {
	a, ok := states["assess"]
	if !ok {
		return nil
	}
	end, err := tokenReviewThrough(tx, epoch, a.CoverageFrom, a.Through)
	if err != nil {
		return err
	}
	a.Through = tokenMeterRuleThrough(end, coverage.Pending, coverage.Frozen, coverage.Unverified)
	states["assess"] = a
	return nil
}
