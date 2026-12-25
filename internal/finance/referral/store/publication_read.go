//go:build unix

package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

// PublishedSet is internal selection state. Only Items may be serialized.
type PublishedSet struct {
	Items []PublicCustomer
	Refs  []string
	Until int64
}

func publicationAgent(ctx context.Context, q queryer, token string, p ident.Proof, now time.Time) (ident.Session, error) {
	row, e := ReadIdentitySession(ctx, q, ident.Digest(token))
	if e != nil {
		return row, e
	}
	if p.Realm() != ident.Agent || p.Check(row, ident.PortalRead, now) != nil || !row.AgencyEnabled || row.IssuedAgencyRevision != row.AgencyRevision {
		return row, ident.ErrForbidden
	}
	return row, nil
}

// PublishedCustomers reads only the current principal's approved field purpose.
// Fixed refs preserve ordinary additions but never survive replacement/revocation.
// The entire fixed set is checked, so paging cannot hide a revoked member.
func (a *ContractTerms) PublishedCustomers(ctx context.Context, token string, p ident.Proof, month, purpose string, refs []string) (PublishedSet, error) {
	return a.publishedCustomers(ctx, month, purpose, refs, func(tx *sql.Tx) (ident.Session, error) {
		return publicationAgent(ctx, tx, token, p, a.now())
	})
}

// PreviewPublishedCustomers uses staff scope to select an existing recipient's
// exact public projection. It does not impersonate a login or calculate money.
// All publication, recipient, source, rule and revocation guards below are shared
// with Finance, in the same read transaction.
func (a *ContractTerms) PreviewPublishedCustomers(ctx context.Context, token string, p ident.Proof, agency, principal, month string) (PublishedSet, error) {
	if !validID(agency) || !validID(principal) {
		return PublishedSet{}, ErrInvalid
	}
	return a.publishedCustomers(ctx, month, "estimate", nil, func(tx *sql.Tx) (ident.Session, error) {
		if _, e := a.check(ctx, tx, token, p, ident.Read, agency, false); e != nil {
			return ident.Session{}, e
		}
		recipient, e := readPublicationPrincipal(ctx, tx, principal)
		if e != nil {
			return ident.Session{}, e
		}
		var enabled bool
		if e = tx.QueryRowContext(ctx, "SELECT enabled FROM ref_agency WHERE id=?", agency).Scan(&enabled); e != nil {
			return ident.Session{}, e
		}
		if recipient.Agency != agency || !recipient.Enabled || !recipient.Activated || !enabled {
			return ident.Session{}, ErrNotFound
		}
		return ident.Session{AgencyID: agency, PrincipalID: principal, CredentialRevision: recipient.Credential, GrantRevision: recipient.Grant, Enabled: true}, nil
	})
}

func (a *ContractTerms) publishedCustomers(ctx context.Context, month, purpose string, refs []string, selectRecipient func(*sql.Tx) (ident.Session, error)) (PublishedSet, error) {
	out := PublishedSet{Items: []PublicCustomer{}, Refs: []string{}}
	if !publicationPurpose(purpose) || !(EngineScope{SiteID: a.site, SourceEpoch: a.epoch, OriginalMonth: month}).valid() || len(refs) > 500 {
		return out, ErrInvalid
	}
	for i, ref := range refs {
		if !validID(ref) || i > 0 && ref <= refs[i-1] {
			return out, ErrInvalid
		}
	}
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		row, e := selectRecipient(tx)
		if e != nil {
			return e
		}
		args := []any{row.AgencyID, month, purpose, row.PrincipalID}
		filter := ""
		if refs != nil {
			if len(refs) == 0 {
				return nil
			}
			filter = " AND i.id IN (" + strings.TrimSuffix(strings.Repeat("?,", len(refs)), ",") + ")"
			for _, ref := range refs {
				args = append(args, ref)
			}
		}
		all, orgSet, userSet, e := a.publishedCandidates(ctx, tx, row, month, purpose, filter, args)
		if e != nil {
			return e
		}
		if len(all) > 500 || len(orgSet) > 500 || len(userSet) > 500 {
			return ErrSourceLimit
		}
		if refs != nil && len(all) != len(refs) {
			return ErrNotFound
		}
		if len(all) == 0 {
			return nil
		}
		orgs := []string{}
		for org := range orgSet {
			orgs = append(orgs, org)
		}
		slices.Sort(orgs)
		users := []int64{}
		for u := range userSet {
			users = append(users, u)
		}
		slices.Sort(users)
		from, to := all[0].plan.PeriodFrom, all[0].plan.PeriodUntil
		for _, c := range all {
			if c.plan.PeriodFrom != from || c.plan.PeriodUntil != to {
				return ErrSchema
			}
		}
		guards, e := a.publicationBasis(ctx, tx, row.AgencyID, orgs, users, from, to)
		if e != nil {
			return e
		}
		var ruleGuards map[string]string
		if purpose == "estimate" {
			ruleGuards, e = a.estimateRuleBasis(ctx, tx, row.AgencyID, orgs)
			if e != nil {
				return e
			}
		}
		admissions := map[string]bool{}
		for _, c := range all {
			valid := a.now().Unix() >= c.plan.From && a.now().Unix() < c.plan.Until && time.Now().Unix() < c.plan.SourceUntil &&
				publicationRecipientMatches(c.plan.Principal, publicationPrincipal{ID: row.PrincipalID, Agency: row.AgencyID, Credential: row.CredentialRevision, Grant: row.GrantRevision, Enabled: row.Enabled, Activated: true}) && guards.hash(c.plan) == c.plan.Dependency
			if a.s.id.Environment == "real" {
				allowed, err := a.publishedAdmission(ctx, tx, c.plan, admissions)
				if err != nil {
					return err
				}
				valid = valid && allowed
			}
			if purpose == "estimate" {
				valid = valid && c.plan.Estimate != nil && c.plan.Estimate.TrialID == c.trial && c.plan.Estimate.TrialDigest == c.trialHash && c.plan.Estimate.RuleGuard == ruleGuards[c.plan.Org]
				if c.plan.Estimate != nil && (c.item.Monthly != nil) != (c.plan.Estimate.MonthlyConsentRef != "") {
					return ErrSchema
				}
			} else if c.plan.Estimate != nil || c.trial != "" {
				return ErrSchema
			}
			if purpose == "daily" {
				valid = valid && c.plan.Daily != nil && c.plan.Daily.SnapshotID == c.dailyID && c.plan.Daily.SnapshotDigest == c.dailyHash && c.dailyDependency == c.plan.Dependency && c.dailyUntil >= c.plan.SourceUntil
			} else if c.plan.Daily != nil || c.dailyID != "" {
				return ErrSchema
			}
			if !valid {
				if refs != nil {
					return ErrNotFound
				}
				continue
			}
			if !publicPurposeValid(c.item, purpose) {
				return ErrSchema
			}
			out.Items = append(out.Items, c.item)
			out.Refs = append(out.Refs, c.ref)
			if out.Until == 0 || c.plan.Until < out.Until {
				out.Until = c.plan.Until
			}
		}
		return nil
	})
	if e != nil {
		return PublishedSet{}, e
	}
	return out, nil
}

type publishedCandidate struct {
	ref                                 string
	plan                                publicationPlan
	item                                PublicCustomer
	trial, trialHash                    string
	dailyID, dailyHash, dailyDependency string
	dailyUntil                          int64
}

// publishedCandidates reads the recipient's live items and rejects any payload
// that does not match its own plan, plus the organizations and users involved.
func (a *ContractTerms) publishedCandidates(ctx context.Context, tx *sql.Tx, row ident.Session, month, purpose, filter string, args []any) ([]publishedCandidate, map[string]bool, map[int64]bool, error) {
	rows, e := tx.QueryContext(ctx, `SELECT i.id,i.payload,r.payload,COALESCE(x.trial_id,''),COALESCE(t.input_digest,''),
 COALESCE(d.snapshot_id,''),COALESCE(ds.payload_digest,''),COALESCE(json_extract(ds.payload,'$.Dependency'),''),COALESCE(json_extract(ds.payload,'$.SourceUntil'),0)
 FROM ref_edition_live h
   JOIN ref_edition_membership m ON m.edition_id=h.edition_id
   JOIN ref_edition_item i ON i.id=m.item_id
   JOIN ref_edition_guard g ON g.item_id=i.id
   JOIN ref_publication_review r ON r.id=i.review_id
   LEFT JOIN ref_publication_estimate x ON x.review_id=r.id
   LEFT JOIN ref_calc_trial t ON t.id=x.trial_id
   LEFT JOIN ref_publication_daily d ON d.review_id=r.id
   LEFT JOIN ref_day_org_snapshot ds ON ds.id=d.snapshot_id AND ds.site_id=? AND ds.source_epoch=? AND ds.agency_id=r.agency_id AND ds.org_id=r.org_id
		   WHERE h.agency_id=? AND h.month=? AND h.purpose=? AND r.principal_id=? AND g.revoked=0`+filter+" ORDER BY i.id LIMIT 501", append([]any{a.site, a.epoch}, args...)...)
	if e != nil {
		return nil, nil, nil, e
	}
	all := []publishedCandidate{}
	orgSet := map[string]bool{}
	userSet := map[int64]bool{}
	for rows.Next() {
		var id, raw, planRaw string
		var c publishedCandidate
		if e = rows.Scan(&id, &raw, &planRaw, &c.trial, &c.trialHash, &c.dailyID, &c.dailyHash, &c.dailyDependency, &c.dailyUntil); e != nil {
			break
		}
		c.ref = id
		if json.Unmarshal([]byte(raw), &c.item) != nil || json.Unmarshal([]byte(planRaw), &c.plan) != nil || c.item.Ref != id || c.plan.Site != a.site || c.plan.Epoch != a.epoch || c.plan.Agency != row.AgencyID || c.plan.Principal.ID != row.PrincipalID || c.plan.Purpose != purpose || c.plan.Public.Month != month {
			e = ErrSchema
			break
		}
		all = append(all, c)
		orgSet[c.plan.Org] = true
		for _, u := range c.plan.Users {
			userSet[u] = true
		}
	}
	if e == nil {
		e = rows.Err()
	}
	_ = rows.Close()
	if e != nil {
		return nil, nil, nil, e
	}
	return all, orgSet, userSet, nil
}

// publishedAdmission checks a plan's source admission once per read.
func (a *ContractTerms) publishedAdmission(ctx context.Context, tx *sql.Tx, plan publicationPlan, admissions map[string]bool) (bool, error) {
	key := plan.Batch + "/" + plan.Admission
	allowed, seen := admissions[key]
	if !seen {
		if plan.Admission != "" {
			_, err := a.checkBusinessBatch(ctx, tx, plan.Agency, plan.Batch, plan.Admission)
			allowed = err == nil
			if err != nil && !errors.Is(err, ident.ErrForbidden) && !errors.Is(err, ErrNotFound) {
				return false, err
			}
		}
		admissions[key] = allowed
	}
	return allowed, nil
}

// PublicationMonthsCandidates is only a private enumeration hint. Composition
// must verify each month's usable publications before returning a month label.
func (a *ContractTerms) PublicationMonthsCandidates(ctx context.Context, token string, p ident.Proof) ([]string, error) {
	out := []string{}
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		row, e := publicationAgent(ctx, tx, token, p, a.now())
		if e != nil {
			return e
		}
		rows, e := tx.QueryContext(ctx, `SELECT DISTINCT h.month FROM ref_edition_live h JOIN ref_edition_membership m ON m.edition_id=h.edition_id JOIN ref_edition_item i ON i.id=m.item_id JOIN ref_edition_guard g ON g.item_id=i.id JOIN ref_publication_review r ON r.id=i.review_id WHERE h.agency_id=? AND r.principal_id=? AND g.revoked=0 ORDER BY h.month DESC LIMIT 12`, row.AgencyID, row.PrincipalID)
		if e != nil {
			return e
		}
		defer rows.Close()
		for rows.Next() {
			var month string
			if e = rows.Scan(&month); e != nil {
				return e
			}
			out = append(out, month)
		}
		return rows.Err()
	})
	return out, e
}
