//go:build unix

package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math/big"
	"slices"
	"strings"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/terms"
)

// ConsumptionView is an INTERNAL organization review, never a portal DTO.
// Nil amounts mean unresolved, not zero. No commission or cash is inferred.
type ConsumptionView struct {
	AgencyID, OrganizationID, Month, Basis, Status, Reason string
	BatchID, DirectoryVersion                              string
	Sequence, ComputedAt                                   int64
	UsageMicro, SubscriptionMicro                          *int64
	Accounts                                               int
	HistoryVersions                                        []string
	AdmissionID                                            string `json:",omitempty"`
}
type consumptionHistory struct {
	intervals []terms.Interval
	valid     bool
}

// Covers only already normalized intervals, checking the ENTIRE source month.
// Missing slices cannot be replaced by pro-rating the aggregate.
func uniformConsumption(in []terms.Interval, from, to int64, target string, membership bool) bool {
	cursor := from
	for _, i := range in {
		if i.Until <= cursor {
			continue
		}
		if i.From >= to {
			break
		}
		value := i.AgencyID
		if membership {
			value = i.OrganizationID
		}
		if i.From > cursor || value != target {
			return false
		}
		cursor = i.Until
		if cursor >= to {
			return true
		}
	}
	return false
}

// ConsumptionSynthetic reads an accepted source and current approved histories
// in one snapshot. Real-history acceptance is intentionally not enabled yet.
func (a *ContractTerms) ConsumptionSynthetic(ctx context.Context, token string, p ident.Proof, agency, org, batchID string) (ConsumptionView, error) {
	if a.s.id.Environment != "synthetic" {
		return ConsumptionView{}, ErrInvalid
	}
	return a.consumptionSynthetic(ctx, token, p, agency, org, batchID, ident.Read, nil)
}
func (a *ContractTerms) ConsumptionApproved(ctx context.Context, token string, p ident.Proof, agency, org, batchID string) (ConsumptionView, error) {
	if a.s.id.Environment != "real" {
		return ConsumptionView{}, ErrInvalid
	}
	return a.consumptionSynthetic(ctx, token, p, agency, org, batchID, ident.Read, nil)
}
func (a *ContractTerms) consumptionSynthetic(ctx context.Context, token string, p ident.Proof, agency, org, batchID string, need ident.Capability, extra func(*sql.Tx, *ConsumptionView, recon.Batch, []int64) error) (ConsumptionView, error) {
	if !validID(org) || !validDigest(batchID) {
		return ConsumptionView{}, ErrInvalid
	}
	out := ConsumptionView{AgencyID: agency, OrganizationID: org, BatchID: batchID, Status: "pending", Reason: "history_unavailable"}
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		row, e := a.check(ctx, tx, token, p, need, agency, false)
		if e != nil {
			return e
		}
		if e = a.organizationContext(ctx, tx, row, org, agency); e != nil {
			return e
		}
		out.AdmissionID, e = a.checkBusinessBatch(ctx, tx, agency, batchID, "")
		if e != nil {
			return e
		}
		var raw string
		e = tx.QueryRowContext(ctx, "SELECT b.batch_json FROM ref_source_batch b JOIN ref_source_acceptance x ON x.batch_id=b.id WHERE b.id=? AND b.site_id=? AND b.source_epoch=?", batchID, a.site, a.epoch).Scan(&raw)
		if errors.Is(e, sql.ErrNoRows) {
			return ErrNotFound
		}
		if e != nil {
			return e
		}
		var batch recon.Batch
		if json.Unmarshal([]byte(raw), &batch) != nil || batch.From >= batch.To {
			return ErrSchema
		}
		out.Month, out.Basis, out.Sequence, out.ComputedAt = batch.Month, batch.Basis, batch.Sequence, batch.ComputedAt
		var deleted bool
		e = tx.QueryRowContext(ctx, "SELECT v.id,v.deleted FROM ref_org_head h JOIN ref_org_version v ON v.id=h.version_id WHERE h.org_id=? AND h.site_id=? AND h.source_epoch=?", org, a.site, a.epoch).Scan(&out.DirectoryVersion, &deleted)
		if errors.Is(e, sql.ErrNoRows) {
			return nil
		}
		if e != nil {
			return e
		}
		if deleted {
			out.Reason = "directory_retired"
			return nil
		}
		expected, e := directoryMembers(ctx, tx, out.DirectoryVersion)
		if e != nil {
			return e
		}
		assignment, histories, revisions, e := a.consumptionHistories(ctx, tx, org, out.DirectoryVersion, batch)
		if e != nil {
			return e
		}
		if reason := consumptionGap(assignment, histories, expected, batch, agency, org); reason != "" {
			out.Reason = reason
			return nil
		}
		refs := []any{}
		for rev := range revisions {
			refs = append(refs, rev)
			out.HistoryVersions = append(out.HistoryVersions, rev)
		}
		slices.Sort(out.HistoryVersions)
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(refs)), ",")
		var stale int
		e = tx.QueryRowContext(ctx, `SELECT count(*) FROM ref_timeline_org_ref d LEFT JOIN ref_org_head h ON h.org_id=d.org_id AND h.site_id=d.site_id AND h.source_epoch=d.source_epoch WHERE d.revision_id IN (`+placeholders+`) AND (h.version_id IS NULL OR h.version_id<>d.version_id)`, refs...).Scan(&stale)
		if e != nil {
			return e
		}
		if stale > 0 {
			out.Reason = "directory_changed"
			return nil
		}
		u, sub, e := consumptionAmounts(ctx, tx, batchID, histories)
		if e != nil {
			return e
		}
		out.UsageMicro, out.SubscriptionMicro = &u, &sub
		out.Accounts = len(histories)
		out.Status, out.Reason = "ready", ""
		if batch.Basis == "current-calculation" {
			out.Status, out.Reason = "provisional", "source_in_progress"
		}
		if extra != nil {
			accounts := make([]int64, 0, len(histories))
			for id := range histories {
				accounts = append(accounts, id)
			}
			slices.Sort(accounts)
			return extra(tx, &out, batch, accounts)
		}
		return nil
	})
	if e != nil {
		return ConsumptionView{}, e
	}
	return out, nil
}

// directoryMembers reads the bounded roster of one directory version.
func directoryMembers(ctx context.Context, tx *sql.Tx, version string) (map[int64]bool, error) {
	expected := map[int64]bool{}
	rows, e := tx.QueryContext(ctx, "SELECT user_id FROM ref_org_member WHERE version_id=? ORDER BY user_id LIMIT 501", version)
	if e != nil {
		return nil, e
	}
	for rows.Next() {
		var id int64
		if e = rows.Scan(&id); e != nil {
			break
		}
		expected[id] = true
	}
	if e == nil {
		e = rows.Err()
	}
	_ = rows.Close()
	if e != nil {
		return nil, e
	}
	if len(expected) > 500 {
		return nil, ErrSourceLimit
	}
	return expected, nil
}

// consumptionHistories returns the current assignment, the memberships by user
// and the revisions they came from.
func (a *ContractTerms) consumptionHistories(ctx context.Context, tx *sql.Tx, org, version string, batch recon.Batch) (consumptionHistory, map[int64]*consumptionHistory, map[string]bool, error) {
	revisions := map[string]bool{}
	histories := map[int64]*consumptionHistory{}
	assignment := consumptionHistory{}
	// Read full current histories for observed members PLUS former members
	// whose approved intervals overlap this month; never just today's roster.
	rows, e := tx.QueryContext(ctx, `SELECT k.kind,k.user_id,r.id,i.from_at,i.until_at,COALESCE(i.org_id,''),COALESCE(i.agency_id,''),COALESCE(ap.state,'')
   FROM ref_timeline_key k JOIN ref_timeline_head h ON h.scope_id=k.id
   JOIN ref_timeline_rev r ON r.id=h.revision_id AND r.sealed=1
   JOIN ref_timeline_interval i ON i.revision_id=r.id
   LEFT JOIN ref_timeline_approval ap ON ap.revision_id=r.id
   WHERE k.site_id=? AND k.source_epoch=? AND
   ((k.kind='assignment' AND k.org_id=?) OR
   (k.kind='membership' AND (k.user_id IN(SELECT user_id FROM ref_org_member WHERE version_id=?) OR
   EXISTS(SELECT 1 FROM ref_timeline_interval m WHERE m.revision_id=r.id AND m.org_id=? AND m.from_at<? AND m.until_at>?))))
   ORDER BY k.kind,k.user_id,i.from_at LIMIT 50101`, a.site, a.epoch, org, version, org, batch.To, batch.From)
	if e != nil {
		return consumptionHistory{}, nil, nil, e
	}
	n := 0
	for rows.Next() {
		n++
		var kind, rev, approval string
		var id int64
		var in terms.Interval
		if e = rows.Scan(&kind, &id, &rev, &in.From, &in.Until, &in.OrganizationID, &in.AgencyID, &approval); e != nil {
			break
		}
		revisions[rev] = true
		if kind == "assignment" {
			assignment.valid = approval == "used"
			assignment.intervals = append(assignment.intervals, in)
		} else {
			h := histories[id]
			if h == nil {
				h = &consumptionHistory{}
				histories[id] = h
			}
			h.valid = approval == "used"
			h.intervals = append(h.intervals, in)
		}
	}
	if e == nil {
		e = rows.Err()
	}
	_ = rows.Close()
	if e != nil {
		return consumptionHistory{}, nil, nil, e
	}
	if n > 50100 || len(histories) > 500 {
		return consumptionHistory{}, nil, nil, ErrSourceLimit
	}
	return assignment, histories, revisions, nil
}

// consumptionGap explains why the histories cannot cover the whole month.
func consumptionGap(assignment consumptionHistory, histories map[int64]*consumptionHistory, expected map[int64]bool, batch recon.Batch, agency, org string) string {
	if !assignment.valid || !uniformConsumption(assignment.intervals, batch.From, batch.To, agency, false) {
		return "responsibility_requires_slices"
	}
	for id := range expected {
		if histories[id] == nil {
			return "membership_unavailable"
		}
	}
	for _, h := range histories {
		if !h.valid || !uniformConsumption(h.intervals, batch.From, batch.To, org, true) {
			return "membership_requires_slices"
		}
	}
	if len(histories) == 0 {
		return "membership_unavailable"
	}
	return ""
}

// consumptionAmounts sums usage and subscription revenue of the given accounts.
func consumptionAmounts(ctx context.Context, tx *sql.Tx, batchID string, histories map[int64]*consumptionHistory) (int64, int64, error) {
	// At most 500 authorized account IDs; integer accumulation cannot overflow
	// because big.Int is range-checked only once at the final signed total.
	args := []any{batchID}
	for id := range histories {
		args = append(args, id)
	}
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(histories)), ",")
	rows, e := tx.QueryContext(ctx, "SELECT source,revenue_micro FROM ref_source_fact WHERE batch_id=? AND user_id IN ("+placeholders+") ORDER BY user_id,row_no", args...)
	if e != nil {
		return 0, 0, e
	}
	var usage, subscription big.Int
	for rows.Next() {
		var source string
		var amount int64
		if e = rows.Scan(&source, &amount); e != nil {
			break
		}
		switch source {
		case "usage":
			usage.Add(&usage, big.NewInt(amount))
		case "subscription":
			subscription.Add(&subscription, big.NewInt(amount))
		default:
			e = ErrSchema
		}
		if e != nil {
			break
		}
	}
	if e == nil {
		e = rows.Err()
	}
	_ = rows.Close()
	if e != nil {
		return 0, 0, e
	}
	if !usage.IsInt64() || !subscription.IsInt64() {
		return 0, 0, ErrInvalid
	}
	return usage.Int64(), subscription.Int64(), nil
}
