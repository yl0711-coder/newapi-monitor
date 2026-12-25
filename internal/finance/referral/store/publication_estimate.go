//go:build unix

package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"

	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/statement"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/terms"
)

// Evidence is frozen with the independent disclosure review. It never changes
// the underlying reference-only trial into a confirmed or payable amount.
type publicationEstimate struct {
	TrialID, TrialDigest, RuleGuard                           string
	CostEvidenceRef, PolicyAcceptanceRef, InferenceConsentRef string
	MonthlyConsentRef                                         string `json:",omitempty"`
}

// One bounded query for all organizations, not one rule lookup per public row.
func (a *ContractTerms) estimateRuleBasis(ctx context.Context, q publicationQuery, agency string, orgs []string) (map[string]string, error) {
	out := map[string]string{}
	if len(orgs) < 1 || len(orgs) > 500 {
		return out, ErrSourceLimit
	}
	args := []any{a.site, a.epoch, agency}
	for _, org := range orgs {
		args = append(args, org)
	}
	marks := strings.TrimSuffix(strings.Repeat("?,", len(orgs)), ",")
	rows, e := q.QueryContext(ctx, `SELECT k.kind,COALESCE(k.org_id,''),COALESCE(h.revision_id,''),COALESCE(ap.state,'')
 FROM ref_timeline_key k LEFT JOIN ref_timeline_head h ON h.scope_id=k.id
 LEFT JOIN ref_timeline_approval ap ON ap.revision_id=h.revision_id
 WHERE k.site_id=? AND k.source_epoch=? AND k.agency_id=?
 AND (k.kind='default' OR (k.kind='override' AND k.org_id IN (`+marks+`))) ORDER BY k.kind,k.org_id LIMIT 502`, args...)
	if e != nil {
		return out, e
	}
	defer rows.Close()
	var defaults []string
	overrides := map[string][]string{}
	n := 0
	for rows.Next() {
		n++
		var kind, org, head, state string
		if e = rows.Scan(&kind, &org, &head, &state); e != nil {
			return out, e
		}
		if kind == "default" {
			defaults = []string{head, state}
		} else {
			overrides[org] = []string{head, state}
		}
	}
	if e = rows.Err(); e != nil {
		return out, e
	}
	if n > 501 {
		return out, ErrSourceLimit
	}
	for _, org := range orgs {
		raw, _ := json.Marshal(struct {
			Algorithm         string
			Default, Override []string
		}{trialAlgorithm, defaults, overrides[org]})
		out[org] = digest(string(raw))
	}
	return out, nil
}

func (a *ContractTerms) prepareEstimate(ctx context.Context, tx *sql.Tx, in PublicationRequest, batch recon.Batch, accounts []int64, plan *publicationPlan) error {
	var raw, hash, dependency string
	e := tx.QueryRowContext(ctx, `SELECT payload,input_digest,dependency_digest FROM ref_calc_trial
 WHERE id=? AND site_id=? AND source_epoch=? AND agency_id=? AND org_id=? AND batch_id=?`, in.TrialID, a.site, a.epoch, in.AgencyID, in.OrganizationID, plan.Batch).Scan(&raw, &hash, &dependency)
	if errors.Is(e, sql.ErrNoRows) {
		return ErrNotFound
	}
	if e != nil {
		return e
	}
	var trial TrialView
	if json.Unmarshal([]byte(raw), &trial) != nil || digest(raw) != hash || dependency != trial.Dependencies {
		return ErrSchema
	}
	if in.MonthlyConsentRef != "" {
		return a.prepareMonthlyStatement(ctx, tx, in, batch, accounts, plan, trial, hash, dependency)
	}
	if trial.Status != "reference_only" || trial.Method != string(terms.Profit) || trial.Algorithm != trialAlgorithm || trial.CommissionFen == nil || *trial.CommissionFen < 0 || trial.PolicyRef == "" || trial.AgreementRef == "" || len(trial.RuleVersions) == 0 || trial.Consumption.BatchID != plan.Batch || trial.Consumption.OrganizationID != in.OrganizationID || trial.Consumption.AgencyID != in.AgencyID || trial.Consumption.Month != batch.Month || !estimateSourceReady(batch.Basis, trial.Consumption) {
		return ErrConflict
	}
	users := slices.Clone(trial.SourceUsers)
	slices.Sort(users)
	if !slices.Equal(users, plan.Users) {
		return ErrConflict
	}
	current, e := a.trialDependencies(ctx, tx, TrialRequest{AgencyID: in.AgencyID, OrganizationID: in.OrganizationID}, plan.Batch, trial.SourceUsers)
	if e != nil {
		return e
	}
	if current != dependency {
		return ErrConflict
	}
	// Reject quote/unknown ROWS, even when their amounts are zero or cancel out.
	// Known totals alone cannot establish a complete cost basis.
	if len(accounts) > 0 {
		args := []any{plan.Batch}
		for _, id := range accounts {
			args = append(args, id)
		}
		var bad int
		e = tx.QueryRowContext(ctx, `SELECT count(*) FROM ref_source_fact WHERE batch_id=? AND source='usage' AND user_id IN (`+strings.TrimSuffix(strings.Repeat("?,", len(accounts)), ",")+`) AND kind<>'agreed_allocation'`, args...).Scan(&bad)
		if e != nil {
			return e
		}
		if bad != 0 {
			return ErrConflict
		}
	}
	guards, e := a.estimateRuleBasis(ctx, tx, in.AgencyID, []string{in.OrganizationID})
	if e != nil {
		return e
	}
	plan.Estimate = &publicationEstimate{TrialID: in.TrialID, TrialDigest: hash, RuleGuard: guards[in.OrganizationID], CostEvidenceRef: in.CostEvidenceRef, PolicyAcceptanceRef: in.PolicyAcceptanceRef, InferenceConsentRef: in.InferenceConsentRef}
	amount := strconv.FormatInt(*trial.CommissionFen, 10)
	plan.Public.EstimateFen = &amount
	plan.Public.EstimateStatus = "estimate_not_payable"
	plan.Public.Coverage = "仅获准的本月预计收益，非结算单、非应付；数据更正后需重新审批"
	return nil
}

// Source coverage remains provisional for current calculations. It does not
// override the separate complete-cost/policy/consent and row-quality checks.
func estimateSourceReady(basis string, c ConsumptionView) bool {
	return basis == "fixed-close" && c.Status == "ready" && c.Reason == "" ||
		basis == "current-calculation" && c.Status == "provisional" && c.Reason == "source_in_progress"
}

func (a *ContractTerms) checkEstimateBinding(ctx context.Context, q queryer, p publicationPlan) error {
	if p.Purpose != "estimate" || p.Estimate == nil || !validID(p.Estimate.TrialID) || !validDigest(p.Estimate.TrialDigest) || !validDigest(p.Estimate.RuleGuard) || !validText(p.Estimate.CostEvidenceRef, 160) || !validText(p.Estimate.PolicyAcceptanceRef, 160) || !validText(p.Estimate.InferenceConsentRef, 160) {
		return ErrSchema
	}
	if (p.Public.Monthly != nil) != (p.Estimate.MonthlyConsentRef != "") || p.Estimate.MonthlyConsentRef != "" && !validText(p.Estimate.MonthlyConsentRef, 160) {
		return ErrSchema
	}
	var hash string
	e := q.QueryRowContext(ctx, `SELECT input_digest FROM ref_calc_trial WHERE id=? AND site_id=? AND source_epoch=? AND agency_id=? AND org_id=? AND batch_id=?`, p.Estimate.TrialID, p.Site, p.Epoch, p.Agency, p.Org, p.Batch).Scan(&hash)
	if e != nil {
		return e
	}
	if hash != p.Estimate.TrialDigest {
		return ErrConflict
	}
	return nil
}

func publicPurposeValid(item PublicCustomer, purpose string) bool {
	if item.Monthly != nil {
		return purpose == "estimate" && item.UsageMicro == nil && len(item.Days) == 0 && item.DailyCostBasis == "" && item.EstimateStatus == "estimate_not_payable" && statement.Valid(item.Monthly, item.EstimateFen)
	}
	if purpose == "daily" {
		return publicDailyValid(item)
	}
	if len(item.Days) != 0 || item.DailyCostBasis != "" {
		return false
	}
	switch purpose {
	case "roster":
		return item.UsageMicro == nil && item.EstimateFen == nil && item.EstimateStatus == ""
	case "usage":
		return item.UsageMicro != nil && item.EstimateFen == nil && item.EstimateStatus == ""
	case "estimate":
		if item.UsageMicro != nil || item.EstimateFen == nil || item.EstimateStatus != "estimate_not_payable" {
			return false
		}
		n, e := strconv.ParseInt(*item.EstimateFen, 10, 64)
		return e == nil && n >= 0 && strconv.FormatInt(n, 10) == *item.EstimateFen
	default:
		return false
	}
}
