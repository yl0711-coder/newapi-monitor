//go:build unix

package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

type publicationDaily struct {
	SnapshotID, SnapshotDigest, CostConsentRef, BasisConsentRef string
}

func dailyCostBasis(s string) bool {
	return s == "before_company_adjustments" || s == "after_company_adjustments"
}

func dailyPublic(view DailyOrganizationView) (PublicCustomer, error) {
	if view.Status != "ready" || view.Reason != "" || view.Algorithm != "organization-daily-projection/1" || !dailyCostBasis(view.CostBasis) || len(view.Rows) < 1 || len(view.Rows) > 31 {
		return PublicCustomer{}, ErrConflict
	}
	zone := time.FixedZone("Asia/Shanghai", 8*3600)
	out := PublicCustomer{Alias: view.Name, Month: view.Month, Basis: "current-calculation", Coverage: "按获准组织及责任期展示；成本为来源账单分摊或估算，待核项不当零，不代表整月完整或结算", AsOf: strconv.FormatInt(view.ComputedAt, 10), From: time.Unix(view.PeriodFrom, 0).In(zone).Format("2006-01-02"), Until: time.Unix(view.PeriodUntil, 0).In(zone).Format("2006-01-02"), DailyCostBasis: view.CostBasis, Days: []PublicOrganizationDay{}}
	amount := func(n *int64) *string {
		if n == nil {
			return nil
		}
		s := strconv.FormatInt(*n, 10)
		return &s
	}
	for _, r := range view.Rows {
		if r.OrganizationID != view.OrganizationID || r.AgencyID != view.AgencyID || r.Name != view.Name {
			return PublicCustomer{}, ErrSchema
		}
		out.Days = append(out.Days, PublicOrganizationDay{r.Day, amount(r.RevenueMicro), amount(r.CostMicro), r.RevenueStatus, r.CostStatus})
	}
	if !publicDailyValid(out) {
		return PublicCustomer{}, ErrSchema
	}
	return out, nil
}

// Amounts are frozen at calculation time. Approval never scans original facts
// or recomputes a financial value under the writer lock.
func (a *ContractTerms) dailyPublicationPlan(ctx context.Context, token string, p ident.Proof, in PublicationRequest, out publicationPlan) (publicationPlan, error) {
	if a.s.id.Environment != "synthetic" {
		return out, ErrInvalid
	}
	err := a.s.Read(ctx, func(tx *sql.Tx) error {
		row, err := a.check(ctx, tx, token, p, ident.Prepare, in.AgencyID, true)
		if err != nil {
			return err
		}
		if err = a.organizationContext(ctx, tx, row, in.OrganizationID, in.AgencyID); err != nil {
			return err
		}
		var raw, hash string
		err = tx.QueryRowContext(ctx, "SELECT payload,payload_digest FROM ref_day_org_snapshot WHERE id=? AND site_id=? AND source_epoch=? AND agency_id=? AND org_id=? AND batch_id=?", in.DailySnapshotID, a.site, a.epoch, in.AgencyID, in.OrganizationID, out.Batch).Scan(&raw, &hash)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		var view DailyOrganizationView
		if digest(raw) != hash || json.Unmarshal([]byte(raw), &view) != nil || view.OrganizationID != out.Org || view.AgencyID != out.Agency || view.BatchID != out.Batch {
			return ErrSchema
		}
		if view.SourceUntil < out.SourceUntil || view.Name != in.Alias || view.PeriodUntil <= view.PeriodFrom {
			return ErrConflict
		}
		out.Principal, err = readPublicationPrincipal(ctx, tx, in.PrincipalID)
		if err != nil {
			return err
		}
		if !out.Principal.Enabled || out.Principal.Agency != in.AgencyID {
			return ErrNotFound
		}
		out.Users = slices.Clone(view.SourceUsers)
		out.SelectedUsers = slices.Clone(view.SourceUsers)
		out.PeriodFrom, out.PeriodUntil = view.PeriodFrom, view.PeriodUntil
		out.Dependency, err = a.dailyDependencies(ctx, tx, in.AgencyID, in.OrganizationID, out.Batch, out.Users, out.PeriodFrom, out.PeriodUntil)
		if err != nil {
			return err
		}
		if out.Dependency != view.Dependency {
			return ErrConflict
		}
		out.Public, err = dailyPublic(view)
		if err != nil {
			return err
		}
		out.Daily = &publicationDaily{in.DailySnapshotID, hash, in.DailyCostConsentRef, in.DailyBasisConsentRef}
		return nil
	})
	return out, err
}

func (a *ContractTerms) checkDailyBinding(ctx context.Context, q queryer, p publicationPlan) error {
	if p.Purpose != "daily" || p.Estimate != nil || p.Daily == nil || !validID(p.Daily.SnapshotID) || !validDigest(p.Daily.SnapshotDigest) || !validText(p.Daily.CostConsentRef, 160) || !validText(p.Daily.BasisConsentRef, 160) || !publicDailyValid(p.Public) {
		return ErrSchema
	}
	var hash string
	err := q.QueryRowContext(ctx, "SELECT payload_digest FROM ref_day_org_snapshot WHERE id=? AND site_id=? AND source_epoch=? AND agency_id=? AND org_id=? AND batch_id=?", p.Daily.SnapshotID, p.Site, p.Epoch, p.Agency, p.Org, p.Batch).Scan(&hash)
	if err != nil {
		return err
	}
	if hash != p.Daily.SnapshotDigest {
		return ErrConflict
	}
	return nil
}

func publicDailyValid(p PublicCustomer) bool {
	if p.UsageMicro != nil || p.EstimateFen != nil || p.EstimateStatus != "" || !dailyCostBasis(p.DailyCostBasis) || len(p.Days) < 1 || len(p.Days) > 31 || p.Basis != "current-calculation" {
		return false
	}
	amount := func(s *string) bool {
		if s == nil {
			return false
		}
		n, e := strconv.ParseInt(*s, 10, 64)
		return e == nil && strconv.FormatInt(n, 10) == *s
	}
	prev := ""
	for _, d := range p.Days {
		t, e := time.Parse("2006-01-02", d.Day)
		if e != nil || t.Format("2006-01-02") != d.Day || t.Format("2006-01") != p.Month || d.Day <= prev || d.Day < p.From || d.Day >= p.Until {
			return false
		}
		prev = d.Day
		switch d.RevenueStatus {
		case "known", "provisional":
			if !amount(d.RevenueMicro) {
				return false
			}
		case "partial", "unavailable":
			if d.RevenueMicro != nil {
				return false
			}
		default:
			return false
		}
		switch d.CostStatus {
		case "allocated", "estimated", "provisional":
			if !amount(d.CostMicro) {
				return false
			}
		case "pending", "not_applicable":
			if d.CostMicro != nil {
				return false
			}
		default:
			return false
		}
	}
	return true
}
