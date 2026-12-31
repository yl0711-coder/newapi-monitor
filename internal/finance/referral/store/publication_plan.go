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
	"time"
	"unicode"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/statement"
)

// PublicationRequest proposes explicit synthetic disclosure, never a financial
// entitlement. Estimates additionally require a saved trial and separate
// cost/policy/inference evidence; bills remain closed.
type PublicationRequest struct {
	Key, Reason, AgencyID, OrganizationID, PrincipalID string
	Purpose, Alias, ConsentRef                         string
	ExpectedRevision, ValidFrom, ValidUntil            int64
	TrialID                                            string `json:",omitempty"`
	CostEvidenceRef                                    string `json:",omitempty"`
	PolicyAcceptanceRef                                string `json:",omitempty"`
	InferenceConsentRef                                string `json:",omitempty"`
	MonthlyConsentRef                                  string `json:",omitempty"`
	DailySnapshotID                                    string `json:",omitempty"`
	DailyCostConsentRef                                string `json:",omitempty"`
	DailyBasisConsentRef                               string `json:",omitempty"`
}

func publicationPurpose(p string) bool {
	return p == "roster" || p == "usage" || p == "estimate" || p == "daily"
}

func (in PublicationRequest) valid() bool {
	aliasLimit := 160
	if in.Purpose == "daily" {
		aliasLimit = 512
	}
	if !validID(in.AgencyID) || !validID(in.OrganizationID) || !validID(in.PrincipalID) || !validText(in.Alias, aliasLimit) || !validText(in.ConsentRef, 160) || in.ExpectedRevision < 0 || in.ExpectedRevision == int64(^uint64(0)>>1) || in.ValidFrom <= 0 || in.ValidUntil <= in.ValidFrom || !publicationPurpose(in.Purpose) {
		return false
	}
	if in.Purpose == "estimate" {
		if !validID(in.TrialID) || !validText(in.CostEvidenceRef, 160) || !validText(in.PolicyAcceptanceRef, 160) || !validText(in.InferenceConsentRef, 160) {
			return false
		}
		if in.MonthlyConsentRef != "" && !validText(in.MonthlyConsentRef, 160) {
			return false
		}
	} else if in.TrialID != "" || in.CostEvidenceRef != "" || in.PolicyAcceptanceRef != "" || in.InferenceConsentRef != "" || in.MonthlyConsentRef != "" {
		return false
	}
	if in.Purpose == "daily" {
		if !validID(in.DailySnapshotID) || !validText(in.DailyCostConsentRef, 160) || !validText(in.DailyBasisConsentRef, 160) {
			return false
		}
	} else if in.DailySnapshotID != "" || in.DailyCostConsentRef != "" || in.DailyBasisConsentRef != "" {
		return false
	}
	for _, r := range in.Alias {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

// PublicCustomer is the complete external field whitelist for this batch.
// Internal IDs, rates, source rows and evidence never enter this type. Costs
// occur only in an independently approved daily projection, never old purposes.
type PublicCustomer struct {
	Ref            string                  `json:"ref"`
	Alias          string                  `json:"alias"`
	Month          string                  `json:"month"`
	Basis          string                  `json:"basis"`
	Coverage       string                  `json:"coverage"`
	AsOf           string                  `json:"as_of"`
	From           string                  `json:"from"`
	Until          string                  `json:"until"`
	UsageMicro     *string                 `json:"usage_micro,omitempty"`
	EstimateFen    *string                 `json:"estimate_fen,omitempty"`
	AmountsOnly    bool                    `json:"-"` // Automatic month without a commission rule.
	EstimateStatus string                  `json:"estimate_status,omitempty"`
	Days           []PublicOrganizationDay `json:"days,omitempty"`
	DailyCostBasis string                  `json:"daily_cost_basis,omitempty"`
	Monthly        *statement.View         `json:"monthly,omitempty"`
}
type PublicOrganizationDay struct {
	Day           string  `json:"day"`
	RevenueMicro  *string `json:"revenue_micro"`
	CostMicro     *string `json:"cost_micro"`
	RevenueStatus string  `json:"revenue_status"`
	CostStatus    string  `json:"cost_status"`
}
type publicationPrincipal struct {
	ID, Agency        string
	Credential, Grant int64
	Enabled           bool
	Activated         bool
}
type publicationPlan struct {
	Agency, Org, Batch, Site, Epoch, Purpose, Consent, Dependency string
	Principal                                                     publicationPrincipal
	From, Until, SourceUntil                                      int64
	PeriodFrom, PeriodUntil                                       int64
	Users                                                         []int64
	SelectedUsers                                                 []int64
	Public                                                        PublicCustomer
	Estimate                                                      *publicationEstimate `json:",omitempty"`
	Daily                                                         *publicationDaily    `json:",omitempty"`
	Admission                                                     string               `json:",omitempty"`
}

func (p publicationPlan) hash() string { b, _ := json.Marshal(p); return digest(string(b)) }
func readPublicationPrincipal(ctx context.Context, q queryer, id string) (publicationPrincipal, error) {
	var p publicationPrincipal
	e := q.QueryRowContext(ctx, "SELECT id,agency_id,credential_revision,grant_revision,enabled,(password_record<>'' OR EXISTS(SELECT 1 FROM ref_principal_original o WHERE o.principal_id=ref_principal.id)) FROM ref_principal WHERE id=?", id).Scan(&p.ID, &p.Agency, &p.Credential, &p.Grant, &p.Enabled, &p.Activated)
	if errors.Is(e, sql.ErrNoRows) {
		e = ErrNotFound
	}
	return p, e
}

type publicationQuery interface {
	queryer
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}
type publicationGuardBasis struct {
	membership            map[int64][]string
	relevant              map[string]map[int64]bool
	assignment, directory map[string][]string
	recovery              string
	agency                int64
}

// Four bounded queries for a page, not one query per customer.
func (a *ContractTerms) publicationBasis(ctx context.Context, q publicationQuery, agency string, orgs []string, users []int64, from, to int64) (publicationGuardBasis, error) {
	out := publicationGuardBasis{membership: map[int64][]string{}, relevant: map[string]map[int64]bool{}, assignment: map[string][]string{}, directory: map[string][]string{}}
	if len(orgs) < 1 || len(orgs) > 500 || len(users) > 500 {
		return out, ErrSourceLimit
	}
	marks := func(n int) string {
		if n == 0 {
			return "NULL"
		}
		return strings.TrimSuffix(strings.Repeat("?,", n), ",")
	}
	args := []any{a.site, a.epoch}
	for _, id := range users {
		args = append(args, id)
	}
	for _, id := range orgs {
		args = append(args, id)
	}
	rows, e := q.QueryContext(ctx, `SELECT k.kind,k.user_id,COALESCE(k.org_id,''),COALESCE(h.revision_id,''),COALESCE(ap.state,'')
 FROM ref_timeline_key k LEFT JOIN ref_timeline_head h ON h.scope_id=k.id
 LEFT JOIN ref_timeline_approval ap ON ap.revision_id=h.revision_id
 WHERE k.site_id=? AND k.source_epoch=? AND ((k.kind='membership' AND k.user_id IN (`+marks(len(users))+`)) OR (k.kind='assignment' AND k.org_id IN (`+marks(len(orgs))+`)))
 ORDER BY k.kind,k.user_id,k.org_id LIMIT 1002`, args...)
	if e != nil {
		return out, e
	}
	n := 0
	for rows.Next() {
		n++
		var kind, org, head, approval string
		var user int64
		if e = rows.Scan(&kind, &user, &org, &head, &approval); e != nil {
			break
		}
		if kind == "membership" {
			out.membership[user] = []string{head, approval}
		} else {
			out.assignment[org] = []string{head, approval}
		}
	}
	if e == nil {
		e = rows.Err()
	}
	_ = rows.Close()
	if e != nil {
		return out, e
	}
	if n > 1000 {
		return out, ErrSourceLimit
	}
	args = []any{a.site, a.epoch, from, to}
	for _, id := range users {
		args = append(args, id)
	}
	for _, id := range orgs {
		args = append(args, id)
	}
	rows, e = q.QueryContext(ctx, `SELECT DISTINCT k.user_id,i.org_id FROM ref_timeline_key k JOIN ref_timeline_head h ON h.scope_id=k.id JOIN ref_timeline_interval i ON i.revision_id=h.revision_id WHERE k.kind='membership' AND k.site_id=? AND k.source_epoch=? AND i.until_at>? AND i.from_at<? AND k.user_id IN (`+marks(len(users))+`) AND i.org_id IN (`+marks(len(orgs))+`) LIMIT 50101`, args...)
	if e != nil {
		return out, e
	}
	n = 0
	for rows.Next() {
		n++
		var user int64
		var org string
		if e = rows.Scan(&user, &org); e != nil {
			break
		}
		if out.relevant[org] == nil {
			out.relevant[org] = map[int64]bool{}
		}
		out.relevant[org][user] = true
	}
	if e == nil {
		e = rows.Err()
	}
	_ = rows.Close()
	if e != nil {
		return out, e
	}
	if n > 50100 {
		return out, ErrSourceLimit
	}
	args = []any{a.site, a.epoch}
	for _, id := range orgs {
		args = append(args, id)
	}
	rows, e = q.QueryContext(ctx, "SELECT h.org_id,h.version_id,v.deleted FROM ref_org_head h JOIN ref_org_version v ON v.id=h.version_id WHERE h.site_id=? AND h.source_epoch=? AND h.org_id IN ("+marks(len(orgs))+")", args...)
	if e != nil {
		return out, e
	}
	for rows.Next() {
		var org, version string
		var deleted bool
		if e = rows.Scan(&org, &version, &deleted); e != nil {
			break
		}
		out.directory[org] = []string{version, strconv.FormatBool(deleted)}
	}
	if e == nil {
		e = rows.Err()
	}
	_ = rows.Close()
	if e != nil {
		return out, e
	}
	e = q.QueryRowContext(ctx, "SELECT r.incarnation,a.revision FROM ref_recovery r JOIN ref_agency a ON a.id=? WHERE r.singleton=1 AND r.state='active'", agency).Scan(&out.recovery, &out.agency)
	return out, e
}
func (b publicationGuardBasis) hash(p publicationPlan) string {
	var members [][]any
	for _, u := range p.Users {
		if b.relevant[p.Org][u] || slices.Contains(p.SelectedUsers, u) {
			members = append(members, []any{u, b.membership[u]})
		}
	}
	raw, _ := json.Marshal(struct {
		Batch, Site, Epoch, Recovery string
		Agency                       int64
		Directory, Assignment        []string
		Members                      [][]any
	}{p.Batch, p.Site, p.Epoch, b.recovery, b.agency, b.directory[p.Org], b.assignment[p.Org], members})
	return digest(string(raw))
}
func (a *ContractTerms) checkPublication(ctx context.Context, q publicationQuery, p publicationPlan) error {
	if p.Site != a.site || p.Epoch != a.epoch || a.now().Unix() < p.From || a.now().Unix() >= p.Until || time.Now().Unix() >= p.SourceUntil {
		return ErrConflict
	}
	if p.Purpose != "daily" {
		if a.s.id.Environment == "real" && p.Admission == "" {
			return ErrIdentity
		}
		if _, err := a.checkBusinessBatch(ctx, q, p.Agency, p.Batch, p.Admission); err != nil {
			return err
		}
	}
	principal, e := readPublicationPrincipal(ctx, q, p.Principal.ID)
	if e != nil {
		return e
	}
	if !principal.Enabled || !publicationRecipientMatches(p.Principal, principal) || principal.Agency != p.Agency {
		return ErrConflict
	}
	b, e := a.publicationBasis(ctx, q, p.Agency, []string{p.Org}, p.Users, p.PeriodFrom, p.PeriodUntil)
	if e != nil {
		return e
	}
	if b.hash(p) != p.Dependency {
		return ErrConflict
	}
	if p.Purpose == "daily" {
		return a.checkDailyBinding(ctx, q, p)
	}
	if p.Daily != nil {
		return ErrSchema
	}
	if p.Estimate != nil {
		if e = a.checkEstimateBinding(ctx, q, p); e != nil {
			return e
		}
		guards, err := a.estimateRuleBasis(ctx, q, p.Agency, []string{p.Org})
		if err != nil {
			return err
		}
		if guards[p.Org] != p.Estimate.RuleGuard {
			return ErrConflict
		}
	} else if p.Purpose == "estimate" {
		return ErrSchema
	}
	return nil
}

// The first successful activation consumes the verified first delivery and
// advances credential 1->2. It is not a new recipient or expanded disclosure.
// Later reset/disable/re-enable transitions never restore that allowance.
func publicationRecipientMatches(issued, current publicationPrincipal) bool {
	if issued.ID != current.ID || issued.Agency != current.Agency || issued.Grant != current.Grant || !current.Enabled {
		return false
	}
	if issued.Credential == current.Credential && issued.Activated == current.Activated {
		return true
	}
	return !issued.Activated && issued.Credential == 1 && current.Credential == 2 && current.Activated
}
func (a *ContractTerms) publicationPlan(ctx context.Context, token string, proof ident.Proof, in PublicationRequest, batch string, sourceUntil int64) (publicationPlan, error) {
	var out publicationPlan
	if !in.valid() || !validDigest(batch) || sourceUntil <= time.Now().Unix() || in.ValidUntil > sourceUntil || a.now().Unix() < in.ValidFrom || a.now().Unix() >= in.ValidUntil {
		return out, ErrInvalid
	}
	out = publicationPlan{Agency: in.AgencyID, Org: in.OrganizationID, Batch: batch, Site: a.site, Epoch: a.epoch, Purpose: in.Purpose, Consent: in.ConsentRef, From: in.ValidFrom, Until: in.ValidUntil, SourceUntil: sourceUntil}
	if in.Purpose == "daily" {
		return a.dailyPublicationPlan(ctx, token, proof, in, out)
	}
	v, e := a.consumptionSynthetic(ctx, token, proof, in.AgencyID, in.OrganizationID, batch, ident.Prepare, func(tx *sql.Tx, c *ConsumptionView, b recon.Batch, accounts []int64) error {
		var e error
		out.Admission = c.AdmissionID
		out.Principal, e = readPublicationPrincipal(ctx, tx, in.PrincipalID)
		if e != nil {
			return e
		}
		if !out.Principal.Enabled || out.Principal.Agency != in.AgencyID {
			return ErrNotFound
		}
		for _, u := range b.Users {
			out.Users = append(out.Users, u.ID)
		}
		slices.Sort(out.Users)
		out.SelectedUsers = append([]int64{}, accounts...)
		slices.Sort(out.SelectedUsers)
		out.PeriodFrom, out.PeriodUntil = b.From, b.To
		guards, e := a.publicationBasis(ctx, tx, in.AgencyID, []string{in.OrganizationID}, out.Users, b.From, b.To)
		if e != nil {
			return e
		}
		out.Dependency = guards.hash(out)
		zone := time.FixedZone("Asia/Shanghai", 8*3600)
		out.Public = PublicCustomer{Alias: in.Alias, Month: b.Month, Basis: b.Basis, Coverage: "仅有来源月度合计；不代表日明细或当月完整水位", AsOf: "", From: time.Unix(b.From, 0).In(zone).Format("2006-01-02"), Until: time.Unix(b.To, 0).In(zone).Format("2006-01-02")}
		if b.ComputedAt > 0 {
			out.Public.AsOf = strconv.FormatInt(b.ComputedAt, 10)
		}
		if in.Purpose == "usage" {
			amount := strconv.FormatInt(*c.UsageMicro, 10)
			out.Public.UsageMicro = &amount
		}
		if in.Purpose == "estimate" {
			if e = a.prepareEstimate(ctx, tx, in, b, accounts, &out); e != nil {
				return e
			}
		}
		return nil
	})
	if e != nil {
		return out, e
	}
	if v.UsageMicro == nil || out.Dependency == "" {
		return out, ErrConflict
	}
	return out, nil
}

// PublicationPreview is ephemeral and creates no review or live version.
func (a *ContractTerms) PublicationPreview(ctx context.Context, token string, p ident.Proof, in PublicationRequest, batch string, sourceUntil int64) (PublicCustomer, string, error) {
	plan, e := a.publicationPlan(ctx, token, p, in, batch, sourceUntil)
	if e != nil {
		return PublicCustomer{}, "", e
	}
	return plan.Public, plan.hash(), nil
}
