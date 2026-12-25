package store

import (
	"context"
	"database/sql"
	"slices"
	"strconv"
	"strings"

	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/statement"
)

// This extends only an explicitly consented monthly estimate disclosure.
// Existing estimate approvals never acquire revenue, cost, profit or rule fields.
func (a *ContractTerms) prepareMonthlyStatement(ctx context.Context, tx *sql.Tx, in PublicationRequest, batch recon.Batch, accounts []int64, plan *publicationPlan, trial TrialView, hash, dependency string) error {
	if !supportedTrial(trial) || trial.RateBPS == nil || trial.PolicyRef == "" || trial.AgreementRef == "" || len(trial.RuleVersions) == 0 || trial.Consumption.UsageMicro == nil || trial.Consumption.BatchID != plan.Batch || trial.Consumption.OrganizationID != in.OrganizationID || trial.Consumption.AgencyID != in.AgencyID || trial.Consumption.Month != batch.Month || !estimateSourceReady(batch.Basis, trial.Consumption) {
		return ErrConflict
	}
	users := slices.Clone(trial.SourceUsers)
	slices.Sort(users)
	if !slices.Equal(users, plan.Users) {
		return ErrConflict
	}
	current, err := a.trialDependencies(ctx, tx, TrialRequest{AgencyID: in.AgencyID, OrganizationID: in.OrganizationID}, plan.Batch, trial.SourceUsers)
	if err != nil {
		return err
	}
	if current != dependency {
		return ErrConflict
	}
	v := &statement.View{RevenueMicro: strconv.FormatInt(*trial.Consumption.UsageMicro, 10), CostBasis: trial.CostBasis, Method: trial.Method, RateBPS: strconv.FormatInt(*trial.RateBPS, 10), CostStatus: "pending"}
	var estimate *string
	if trial.Method == "revenue" && trial.CommissionFen != nil {
		fen := strconv.FormatInt(*trial.CommissionFen, 10)
		estimate = &fen
	}
	if trial.Status == "reference_only" && trial.CostMicro != nil && trial.ProfitMicro != nil && trial.CommissionFen != nil {
		cost, profit, fen := strconv.FormatInt(*trial.CostMicro, 10), strconv.FormatInt(*trial.ProfitMicro, 10), strconv.FormatInt(*trial.CommissionFen, 10)
		v.CostMicro, v.ProfitMicro, estimate, v.CostStatus = &cost, &profit, &fen, "allocated"
		// Include zero-valued quoted rows: a zero amount does not prove quality.
		if len(accounts) > 0 {
			args := []any{plan.Batch}
			for _, id := range accounts {
				args = append(args, id)
			}
			var quotes int
			err = tx.QueryRowContext(ctx, "SELECT count(*) FROM ref_source_fact WHERE batch_id=? AND source='usage' AND kind='quote_estimate' AND user_id IN ("+strings.TrimSuffix(strings.Repeat("?,", len(accounts)), ",")+")", args...).Scan(&quotes)
			if err != nil {
				return err
			}
			if quotes > 0 || trial.CostQuality == "estimate_included" {
				v.CostStatus = "estimated"
			}
		}
	} else if (trial.Status != "pending" && !(trial.Method == "revenue" && trial.Status == "reference_only")) || trial.Reason != "cost_unknown" && trial.Reason != "cost_basis_unavailable" {
		return ErrConflict
	}
	if !statement.Valid(v, estimate) {
		return ErrSchema
	}
	guards, err := a.estimateRuleBasis(ctx, tx, in.AgencyID, []string{in.OrganizationID})
	if err != nil {
		return err
	}
	plan.Estimate = &publicationEstimate{TrialID: in.TrialID, TrialDigest: hash, RuleGuard: guards[in.OrganizationID], CostEvidenceRef: in.CostEvidenceRef, PolicyAcceptanceRef: in.PolicyAcceptanceRef, InferenceConsentRef: in.InferenceConsentRef, MonthlyConsentRef: in.MonthlyConsentRef}
	plan.Public.Monthly, plan.Public.EstimateFen, plan.Public.EstimateStatus = v, estimate, "estimate_not_payable"
	plan.Public.Coverage = "按获准组织及月份归集；本版收入按钱包净消费，订阅单列且未纳入本次分成；成本分摊或暂估、缺项标待核；预计分成非结算或应付"
	return nil
}
