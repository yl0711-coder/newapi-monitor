//go:build unix

package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math/big"
	"strings"

	"github.com/yl0711-coder/newapi-monitor/internal/finance/margin"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/terms"
)

// TrialRequest selects a comparison assumption, not an approved cost policy.
// It must enter via an authorized command, never a portal or automatic GET.
type TrialRequest struct{ Key, Reason, AgencyID, OrganizationID, CostBasis string }

const trialAlgorithm = "organization-net-profit/1"
const revenueTrialAlgorithm = "organization-net-revenue/1"

func supportedTrial(v TrialView) bool {
	return v.Method == string(terms.Profit) && v.Algorithm == trialAlgorithm || v.Method == string(terms.Revenue) && v.Algorithm == revenueTrialAlgorithm
}
func validTrialVersion(v TrialView) bool {
	return supportedTrial(v) || v.Algorithm == trialAlgorithm && (v.Method == "" || v.Method == string(terms.Paid))
}

func (t TrialRequest) valid() bool {
	return validText(t.Key, 96) && validText(t.Reason, 500) && validID(t.AgencyID) && validID(t.OrganizationID) && (t.CostBasis == "after_company_adjustments" || t.CostBasis == "before_company_adjustments")
}

// TrialView is an internal reference result, not a payable or portal projection.
type TrialView struct {
	ID, Status, Reason, CostBasis, CostQuality           string
	Algorithm, PolicyRef, AgreementRef                   string
	RuleVersions                                         []string
	Consumption                                          ConsumptionView
	RateBPS                                              *int64
	Method                                               string
	CostMicro, ProfitMicro, CommissionFen, RetainedMicro *int64
	// Internal dependency material is NEVER part of a portal object.
	Dependencies string
	SourceUsers  []int64
}

func (a *ContractTerms) trialDependencies(ctx context.Context, q queryer, in TrialRequest, batch string, users []int64) (string, error) {
	// Cover all source accounts, including not-yet-attributed accounts, so adding
	// a historical member cannot leave a previously computed trial silently valid.
	if len(users) > 500 {
		return "", ErrSourceLimit
	}
	params := []any{a.site, a.epoch, in.AgencyID, in.OrganizationID, in.OrganizationID, in.AgencyID}
	placeholders := "NULL"
	if len(users) > 0 {
		placeholders = strings.TrimSuffix(strings.Repeat("?,", len(users)), ",")
		for _, id := range users {
			params = append(params, id)
		}
	}
	reader, ok := q.(interface {
		QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	})
	if !ok {
		return "", ErrInvalid
	}
	rows, e := reader.QueryContext(ctx, `SELECT k.kind,k.user_id,COALESCE(k.org_id,''),COALESCE(k.agency_id,''),COALESCE(h.revision_id,''),COALESCE(ap.state,'')
 FROM ref_timeline_key k LEFT JOIN ref_timeline_head h ON h.scope_id=k.id LEFT JOIN ref_timeline_approval ap ON ap.revision_id=h.revision_id
 WHERE k.site_id=? AND k.source_epoch=? AND ((k.kind='default' AND k.agency_id=?) OR
 (k.kind='assignment' AND k.org_id=?) OR (k.kind='override' AND k.org_id=? AND k.agency_id=?) OR
 (k.kind='membership' AND k.user_id IN (`+placeholders+`))) ORDER BY k.kind,k.user_id,k.org_id,k.agency_id LIMIT 504`, params...)
	if e != nil {
		return "", e
	}
	values := [][]any{}
	for rows.Next() {
		var kind, org, agency, rev, approval string
		var user int64
		if e = rows.Scan(&kind, &user, &org, &agency, &rev, &approval); e != nil {
			break
		}
		values = append(values, []any{kind, user, org, agency, rev, approval})
	}
	if e == nil {
		e = rows.Err()
	}
	_ = rows.Close()
	if e != nil {
		return "", e
	}
	if len(values) > 503 {
		return "", ErrSourceLimit
	}
	var version, recovery string
	var revision int64
	e = q.QueryRowContext(ctx, `SELECT h.version_id,r.incarnation,a.revision FROM ref_org_head h JOIN ref_recovery r ON r.singleton=1 JOIN ref_agency a ON a.id=? WHERE h.org_id=? AND h.site_id=? AND h.source_epoch=?`, in.AgencyID, in.OrganizationID, a.site, a.epoch).Scan(&version, &recovery, &revision)
	if e != nil {
		return "", e
	}
	admission, e := a.checkBusinessBatch(ctx, q, in.AgencyID, batch, "")
	if e != nil {
		return "", e
	}
	raw, _ := json.Marshal(struct {
		Batch, Directory, Recovery string
		Agency                     int64
		Heads                      [][]any
		Admission                  string `json:",omitempty"`
	}{batch, version, recovery, revision, values, admission})
	return digest(string(raw)), nil
}
func (a *ContractTerms) makeTrial(ctx context.Context, token string, p ident.Proof, in TrialRequest, batchID string) (TrialView, error) {
	out := TrialView{Status: "pending", Reason: "history_unavailable", CostBasis: in.CostBasis, Algorithm: trialAlgorithm}
	// Every calculation uses one consistent snapshot, including source and rules.
	view, e := a.consumptionSynthetic(ctx, token, p, in.AgencyID, in.OrganizationID, batchID, ident.Prepare,
		func(tx *sql.Tx, c *ConsumptionView, b recon.Batch, accounts []int64) error {
			for _, u := range b.Users {
				out.SourceUsers = append(out.SourceUsers, u.ID)
			}
			var err error
			out.Dependencies, err = a.trialDependencies(ctx, tx, in, batchID, out.SourceUsers)
			if err != nil {
				return err
			}
			defaults, overrides, ok, err := a.trialRules(ctx, tx, in, &out)
			if err != nil || !ok {
				return err
			}
			rule, reason, err := terms.StableRule(defaults, overrides, b.From, b.To)
			if err != nil {
				return err
			}
			if reason != "" {
				out.Reason = reason
				return nil
			}
			rate := rule.RateBPS
			out.RateBPS = &rate
			out.Method = string(rule.Method)
			out.PolicyRef, out.AgreementRef = rule.PolicyRef, rule.AgreementRef
			if rule.Method != terms.Profit && rule.Method != terms.Revenue {
				out.Reason = "method_requires_policy"
				return nil
			}
			if rule.Method == terms.Revenue {
				out.Algorithm = revenueTrialAlgorithm
				if *c.UsageMicro < 0 {
					out.Reason = "refund_policy_unconfigured"
					return nil
				}
				calc, err := margin.PreviewCommission(margin.CNY, margin.BeforeSharedCosts, rate, []margin.CustomerProfit{{CustomerID: in.OrganizationID, ProfitMicroUnits: *c.UsageMicro}})
				if err != nil {
					return ErrInvalid
				}
				fen := calc.CommissionCents
				out.CommissionFen = &fen
			}
			cost, ok, err := trialCost(in, b, accounts, rule.Method, &out)
			if err != nil || !ok {
				return err
			}
			profit := new(big.Int).Sub(big.NewInt(*c.UsageMicro), cost)
			if !profit.IsInt64() {
				return ErrInvalid
			}
			calc, err := margin.PreviewCommission(margin.CNY, margin.BeforeSharedCosts, rate, []margin.CustomerProfit{{CustomerID: in.OrganizationID, ProfitMicroUnits: profit.Int64()}})
			if err != nil {
				return ErrInvalid
			}
			if rule.Method == terms.Revenue {
				calc.CommissionCents = *out.CommissionFen
				retained := new(big.Int).Sub(profit, new(big.Int).Mul(big.NewInt(calc.CommissionCents), big.NewInt(margin.MicroPerCent)))
				if !retained.IsInt64() {
					return ErrInvalid
				}
				calc.RetainedProfitMicroUnits = retained.Int64()
			}
			k, n, fen, retained := cost.Int64(), profit.Int64(), calc.CommissionCents, calc.RetainedProfitMicroUnits
			out.CostMicro, out.ProfitMicro, out.CommissionFen, out.RetainedMicro = &k, &n, &fen, &retained
			out.Status, out.Reason = "reference_only", "not_settlement_authorized"
			return nil
		})
	if e != nil {
		return TrialView{}, e
	}
	out.Consumption = view
	if view.UsageMicro == nil {
		out.Reason = view.Reason
		// Pending histories still freeze their dependency set for later invalidation.
		e = a.s.Read(ctx, func(tx *sql.Tx) error {
			if _, err := a.check(ctx, tx, token, p, ident.Prepare, in.AgencyID, false); err != nil {
				return err
			}
			var raw string
			if err := tx.QueryRowContext(ctx, "SELECT batch_json FROM ref_source_batch WHERE id=?", batchID).Scan(&raw); err != nil {
				return err
			}
			var b recon.Batch
			if json.Unmarshal([]byte(raw), &b) != nil {
				return ErrSchema
			}
			for _, u := range b.Users {
				out.SourceUsers = append(out.SourceUsers, u.ID)
			}
			var err error
			out.Dependencies, err = a.trialDependencies(ctx, tx, in, batchID, out.SourceUsers)
			return err
		})
	}
	return out, e
}

// trialRules loads the default and override rules in force. ok is false when
// out already explains why the trial stays pending.
func (a *ContractTerms) trialRules(ctx context.Context, tx *sql.Tx, in TrialRequest, out *TrialView) (defaults, overrides []terms.Interval, ok bool, err error) {
	for _, target := range []TimelineTarget{{Kind: terms.Default, AgencyID: in.AgencyID}, {Kind: terms.Override, AgencyID: in.AgencyID, OrganizationID: in.OrganizationID}} {
		scope, err := a.scopeID(ctx, tx, target)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, nil, false, err
		}
		head, _, err := termHead(ctx, tx, scope)
		if err != nil {
			return nil, nil, false, err
		}
		if head == "" {
			continue
		}
		out.RuleVersions = append(out.RuleVersions, head)
		approval, err := readTermApproval(ctx, tx, head)
		if err != nil {
			return nil, nil, false, err
		}
		if approval.State != "used" {
			return nil, nil, false, ErrConflict
		}
		periods, err := loadIntervals(ctx, tx, head)
		if err != nil {
			return nil, nil, false, err
		}
		refs, err := loadDirectoryRefs(ctx, tx, head)
		if err != nil {
			return nil, nil, false, err
		}
		if err = a.checkOrgRefs(ctx, tx, refs); errors.Is(err, ErrConflict) {
			out.Reason = "directory_changed"
			return nil, nil, false, nil
		} else if err != nil {
			return nil, nil, false, err // A failed read is not a directory change.
		}
		if target.Kind == terms.Default {
			defaults = periods
		} else {
			overrides = periods
		}
	}
	return defaults, overrides, true, nil
}

// trialCost sums the selected accounts' cost on the requested basis. ok is
// false when out already explains why no cost can be shown.
func trialCost(in TrialRequest, b recon.Batch, accounts []int64, method terms.Method, out *TrialView) (*big.Int, bool, error) {
	selected := map[int64]bool{}
	for _, id := range accounts {
		selected[id] = true
	}
	var cost big.Int
	out.CostQuality = "unverified"
	for _, u := range b.Users {
		if !selected[u.ID] {
			continue
		}
		if u.UnknownRows > 0 {
			out.Reason = "cost_unknown"
			out.CostQuality = "unknown"
			if method == terms.Revenue {
				out.Status = "reference_only"
			}
			return nil, false, nil
		}
		if u.EstimatedCost != 0 {
			out.CostQuality = "estimate_included"
		}
		if in.CostBasis == "before_company_adjustments" {
			if !b.AdjustmentTrace || u.BeforeCost == nil {
				out.Reason = "cost_basis_unavailable"
				if method == terms.Revenue {
					out.Status = "reference_only"
				}
				return nil, false, nil
			}
			cost.Add(&cost, big.NewInt(*u.BeforeCost))
		} else {
			cost.Add(&cost, big.NewInt(u.ActualCost))
			cost.Add(&cost, big.NewInt(u.EstimatedCost))
		}
	}
	if !cost.IsInt64() {
		return nil, false, ErrInvalid
	}
	return &cost, true, nil
}
