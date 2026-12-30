//go:build unix

package store

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/terms"
)

func trialFixture(t *testing.T, known bool) (*contractFixture, OrganizationVersion, string) {
	t.Helper()
	f := contractFixtureAgencies(t, false, ident.Prepare)
	org := f.observe(t, 17, 0, "内部核对客户", []int64{1, 2})
	consumptionHistories(t, f, org, "ready")
	id := consumptionSourceVariant(t, f.s, "e1", known)
	return f, org, id
}
func trialDefault(t *testing.T, f *contractFixture, base, rate int64, method terms.Method) {
	t.Helper()
	in := contractProposal(t, "trial-default-"+string(rune('0'+base)), base, rate)
	in.Intervals[0].Method = method
	out, e := f.contracts.ProposeDefault(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), in)
	if e != nil {
		t.Fatal(e)
	}
	f.approve(t, out.Resource)
	f.activate(t, out.Resource)
}
func trialRequest(org string) TrialRequest {
	return TrialRequest{Key: "calculate", Reason: "internal comparison", AgencyID: strings.Repeat("b", 32), OrganizationID: org, CostBasis: "after_company_adjustments"}
}
func trialRun(t *testing.T, f *contractFixture, in TrialRequest, batch string) TrialView {
	t.Helper()
	p := f.proof(t, 101, ident.Prepare)
	out, e := f.contracts.EnqueueTrial(bg, f.tokens[101].Token, p, in, batch)
	if e != nil {
		t.Fatal(e)
	}
	l, e := f.s.ClaimRecon(bg, out.Resource, "trial-worker", TrialJobInput(p.Principal(), in, batch))
	if e != nil {
		t.Fatal(e)
	}
	calculate := f.contracts.CalculateTrialSynthetic
	if f.s.id.Environment == "real" {
		calculate = f.contracts.CalculateTrialApproved
	}
	saved, e := calculate(bg, f.tokens[101].Token, p, in, batch, l, time.Now().Add(time.Hour).Unix(), func(context.Context) (ident.Proof, error) { return f.proof(t, 101, ident.Prepare), nil })
	if e != nil {
		t.Fatal(e)
	}
	v, e := f.contracts.ReadTrial(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), saved.Resource, batch, in.AgencyID)
	if e != nil {
		t.Fatal(e)
	}
	return v
}
func TestTrialProfitPersistsAndReusesUnchangedInputs(t *testing.T) {
	f, org, batch := trialFixture(t, true)
	trialDefault(t, f, 0, 2500, terms.Profit)
	in := trialRequest(org.OrganizationID)
	v := trialRun(t, f, in, batch)
	if v.Status != "reference_only" || v.CommissionFen == nil || *v.CommissionFen != 8000 || *v.CostMicro != 160000000 || *v.ProfitMicro != 320000000 || *v.RetainedMicro != 240000000 {
		t.Fatal(v)
	}
	if v.Algorithm != "organization-net-profit/1" || v.PolicyRef == "" || v.AgreementRef == "" || len(v.RuleVersions) != 1 || len(v.Consumption.HistoryVersions) != 3 {
		t.Fatal("calculation lacks rule or membership trace", v)
	}
	in.Key = "same-facts-another-key"
	other := trialRun(t, f, in, batch)
	if other.ID != v.ID || count(t, f.s, "ref_calc_trial") != 1 {
		t.Fatal("unchanged result duplicated")
	}
	trialDefault(t, f, 1, 5000, terms.Profit)
	stale, e := f.contracts.ReadTrial(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), v.ID, batch, in.AgencyID)
	if e != nil || stale.Status != "stale" || stale.CommissionFen != nil || stale.Consumption.UsageMicro != nil {
		t.Fatal("old amount stayed current", stale, e)
	}
	if e = f.s.write(bg, func(c *sql.Conn) error { _, e := c.ExecContext(bg, "DELETE FROM ref_calc_trial"); return e }); e == nil {
		t.Fatal("mutable trial")
	}
}
func TestTrialMissingEvidenceAndExplicitZero(t *testing.T) {
	for _, scenario := range []string{"unconfigured", "unknown", "before-unavailable", "paid", "zero"} {
		t.Run(scenario, func(t *testing.T) {
			f, org, batch := trialFixture(t, scenario != "unknown")
			if scenario != "unconfigured" {
				method := terms.Profit
				if scenario == "paid" {
					method = terms.Paid
				}
				rate := int64(2500)
				if scenario == "zero" {
					rate = 0
				}
				trialDefault(t, f, 0, rate, method)
			}
			in := trialRequest(org.OrganizationID)
			if scenario == "before-unavailable" {
				in.CostBasis = "before_company_adjustments"
			}
			v := trialRun(t, f, in, batch)
			if scenario == "zero" {
				if v.CommissionFen == nil || *v.CommissionFen != 0 || v.RateBPS == nil || *v.RateBPS != 0 {
					t.Fatal("configured zero lost", v)
				}
			} else {
				want := map[string]string{"unconfigured": "terms_unconfigured", "unknown": "cost_unknown", "before-unavailable": "cost_basis_unavailable", "paid": "method_requires_policy"}[scenario]
				if v.Status != "pending" || v.Reason != want || v.CommissionFen != nil || v.Consumption.UsageMicro == nil || *v.Consumption.UsageMicro != 480000000 {
					t.Fatal(v)
				}
			}
		})
	}
}
func TestTrialDependencyChangeDuringCalculationDoesNotCommit(t *testing.T) {
	f, org, batch := trialFixture(t, true)
	trialDefault(t, f, 0, 2500, terms.Profit)
	in := trialRequest(org.OrganizationID)
	p := f.proof(t, 101, ident.Prepare)
	out, e := f.contracts.EnqueueTrial(bg, f.tokens[101].Token, p, in, batch)
	if e != nil {
		t.Fatal(e)
	}
	l, e := f.s.ClaimRecon(bg, out.Resource, "trial-worker", TrialJobInput(p.Principal(), in, batch))
	if e != nil {
		t.Fatal(e)
	}
	_, e = f.contracts.CalculateTrialSynthetic(bg, f.tokens[101].Token, p, in, batch, l, time.Now().Add(time.Hour).Unix(), func(context.Context) (ident.Proof, error) {
		trialDefault(t, f, 1, 5000, terms.Profit)
		return f.proof(t, 101, ident.Prepare), nil
	})
	if !errors.Is(e, ErrConflict) || count(t, f.s, "ref_calc_trial") != 0 {
		t.Fatal("stale calculation adopted", e)
	}
}

func TestTrialNetOrganizationProfitAndLoss(t *testing.T) {
	for _, scenario := range []struct {
		name, first, second string
		profit, fen         int64
	}{{"one-account-loss-offset", "400.000000", "0.000000", 80000000, 2000}, {"overall-loss", "500.000000", "100.000000", -120000000, 0}} {
		t.Run(scenario.name, func(t *testing.T) {
			f := contractFixtureAgencies(t, false, ident.Prepare)
			org := f.observe(t, 17, 0, "同户盈亏合并", []int64{1, 2})
			consumptionHistories(t, f, org, "ready")
			data := "customer_id,customer,user_id,sales_group,upstream,channel_id,revenue_cny,cost_cny,cost_kind,source,estimate_reason\n" +
				"one,客户,1,g,u,1,300.000000," + scenario.first + ",agreed_allocation,usage,\n" +
				"one,客户,2,g,u,1,200.000000," + scenario.second + ",agreed_allocation,usage,\n" +
				"one,客户,1,g,u,1,-20.000000,0.000000,agreed_allocation,usage,\n"
			batch := consumptionSourceText(t, f.s, "e1", data)
			trialDefault(t, f, 0, 2500, terms.Profit)
			out := trialRun(t, f, trialRequest(org.OrganizationID), batch)
			if out.ProfitMicro == nil || *out.ProfitMicro != scenario.profit || out.CommissionFen == nil || *out.CommissionFen != scenario.fen || *out.RetainedMicro != scenario.profit-scenario.fen*10000 {
				t.Fatal("account loss ignored or negative profit hidden", out)
			}
		})
	}
}

func TestTrialCompletionFaultsRollbackAndRetry(t *testing.T) {
	for _, table := range []string{"ref_calc_trial", "ref_job", "ref_audit", "ref_dedup"} {
		t.Run(table, func(t *testing.T) {
			f, org, batch := trialFixture(t, true)
			trialDefault(t, f, 0, 2500, terms.Profit)
			in := trialRequest(org.OrganizationID)
			p := f.proof(t, 101, ident.Prepare)
			job, e := f.contracts.EnqueueTrial(bg, f.tokens[101].Token, p, in, batch)
			if e != nil {
				t.Fatal(e)
			}
			lease, e := f.s.ClaimRecon(bg, job.Resource, "trial-worker", TrialJobInput(p.Principal(), in, batch))
			if e != nil {
				t.Fatal(e)
			}
			audits, dedups := count(t, f.s, "ref_audit"), count(t, f.s, "ref_dedup")
			event := "INSERT"
			if table == "ref_job" {
				event = "UPDATE"
			}
			if e = f.s.write(bg, func(c *sql.Conn) error {
				_, e := c.ExecContext(bg, "CREATE TRIGGER trial_fault BEFORE "+event+" ON "+table+" BEGIN SELECT RAISE(ABORT,'trial fault'); END")
				return e
			}); e != nil {
				t.Fatal(e)
			}
			calculate := func() (Outcome, error) {
				return f.contracts.CalculateTrialSynthetic(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), in, batch, lease, time.Now().Add(time.Hour).Unix(), func(context.Context) (ident.Proof, error) { return f.proof(t, 101, ident.Prepare), nil })
			}
			if _, e = calculate(); e == nil {
				t.Fatal("injection missed")
			}
			state, e := f.contracts.TrialJob(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), in.AgencyID, in.OrganizationID, batch, job.Resource)
			if e != nil || state.State != "running" || state.Result != "" || count(t, f.s, "ref_calc_trial") != 0 || count(t, f.s, "ref_audit") != audits || count(t, f.s, "ref_dedup") != dedups {
				t.Fatal("partial completion", state, e)
			}
			if e = f.s.write(bg, func(c *sql.Conn) error { _, e := c.ExecContext(bg, "DROP TRIGGER trial_fault"); return e }); e != nil {
				t.Fatal(e)
			}
			if _, e = calculate(); e != nil || count(t, f.s, "ref_calc_trial") != 1 || count(t, f.s, "ref_audit") != audits+1 || count(t, f.s, "ref_dedup") != dedups+1 {
				t.Fatal("retry not exact once", e)
			}
		})
	}
}

func TestTrialRevocationAndExpiredLeaseCannotComplete(t *testing.T) {
	for _, scenario := range []string{"revoked", "expired-lease", "different-principal"} {
		t.Run(scenario, func(t *testing.T) {
			f, org, batch := trialFixture(t, true)
			trialDefault(t, f, 0, 2500, terms.Profit)
			in := trialRequest(org.OrganizationID)
			p := f.proof(t, 101, ident.Prepare)
			job, e := f.contracts.EnqueueTrial(bg, f.tokens[101].Token, p, in, batch)
			if e != nil {
				t.Fatal(e)
			}
			lease, e := f.s.ClaimRecon(bg, job.Resource, "trial-worker", TrialJobInput(p.Principal(), in, batch))
			if e != nil {
				t.Fatal(e)
			}
			_, e = f.contracts.CalculateTrialSynthetic(bg, f.tokens[101].Token, p, in, batch, lease, time.Now().Add(time.Hour).Unix(), func(context.Context) (ident.Proof, error) {
				if scenario == "revoked" {
					return ident.Proof{}, ident.ErrForbidden
				}
				if scenario == "different-principal" {
					return f.proof(t, 104, ident.Read), nil
				}
				f.s.now = func() time.Time { return time.Unix(lease.Until, 0) }
				return f.proof(t, 101, ident.Prepare), nil
			})
			if e == nil || count(t, f.s, "ref_calc_trial") != 0 {
				t.Fatal("invalid worker completed", e)
			}
		})
	}
}

func TestVersionElevenUpgradePreservesSources(t *testing.T) {
	o := versionOne(t)
	db, e := openDB(bg, filepath.Join(o.Directory, "referral.sqlite"), false)
	if e != nil {
		t.Fatal(e)
	}
	c, e := db.Conn(bg)
	if e != nil {
		t.Fatal(e)
	}
	for i, script := range migrationScripts()[1:11] {
		if e = upgradeStep(bg, c, i+2, script, Identity{DatabaseID: o.DatabaseID}, o.Environment); e != nil {
			t.Fatal(e)
		}
	}
	id := strings.Repeat("a", 64)
	for _, q := range []string{
		"INSERT INTO ref_source_batch VALUES('" + id + "','main','e1','2026-11','fixed-close',2,'" + id + "','','" + id + "','{\"receipt\":\"v11\"}','{\"batch\":\"v11\"}',1,1)",
		"INSERT INTO ref_source_fact VALUES('" + id + "',1,1,'one','usage',1234567,765432,'agreed_allocation','{\"row\":\"v11\"}')",
		"INSERT INTO ref_source_head VALUES('main','e1','2026-11','fixed-close','" + id + "',1)",
		"INSERT INTO ref_source_acceptance VALUES('" + id + "',1)",
	} {
		if _, e = c.ExecContext(bg, q); e != nil {
			t.Fatal(e)
		}
	}
	_ = c.Close()
	_ = db.Close()
	// Preserve a v11 accepted source's stored bytes and integer amounts.
	r, e := Upgrade(bg, o, filepath.Join(t.TempDir(), "backup"))
	if e != nil || r.FromVersion != 11 || r.ToVersion != SchemaVersion || r.BackupPath == "" {
		t.Fatal(r, e)
	}
	s, e := Open(bg, o)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	if count(t, s, "ref_calc_trial") != 0 || count(t, s, "ref_engine_lock") != 1 || count(t, s, "ref_audit") != 1 {
		t.Fatal("old records changed")
	}
	for _, table := range []string{"ref_source_batch", "ref_source_fact", "ref_source_head", "ref_source_acceptance"} {
		if count(t, s, table) != 1 {
			t.Fatal("old source lost", table)
		}
	}
	if e = s.Read(bg, func(tx *sql.Tx) error {
		var receipt, batch, row string
		var revenue, cost int64
		e := tx.QueryRow("SELECT b.receipt_json,b.batch_json,f.row_json,f.revenue_micro,f.cost_micro FROM ref_source_batch b JOIN ref_source_fact f ON f.batch_id=b.id WHERE b.id=?", id).Scan(&receipt, &batch, &row, &revenue, &cost)
		if e == nil && (receipt != `{"receipt":"v11"}` || batch != `{"batch":"v11"}` || row != `{"row":"v11"}` || revenue != 1234567 || cost != 765432) {
			t.Fatal("old source changed", receipt, batch, row, revenue, cost)
		}
		return e
	}); e != nil {
		t.Fatal(e)
	}
}

func TestTrialPersistedResultReopensAndRemainsScopeChecked(t *testing.T) {
	f, org, batch := trialFixture(t, true)
	trialDefault(t, f, 0, 2500, terms.Profit)
	in := trialRequest(org.OrganizationID)
	v := trialRun(t, f, in, batch)
	proof, outside := f.proof(t, 101, ident.Read), f.proof(t, 104, ident.Read)
	if e := f.s.Close(); e != nil {
		t.Fatal(e)
	}
	s, e := Open(bg, f.options)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	a, e := NewContractTerms(s, testAuthority{}, "main", "e1")
	if e != nil {
		t.Fatal(e)
	}
	got, e := a.ReadTrial(bg, f.tokens[101].Token, proof, v.ID, batch, in.AgencyID)
	if e != nil || got.ID != v.ID || got.CommissionFen == nil || *got.CommissionFen != 8000 || count(t, s, "ref_calc_trial") != 1 {
		t.Fatal("restart lost or recalculated result", got, e)
	}
	if _, e = a.ReadTrial(bg, f.tokens[104].Token, outside, v.ID, batch, in.AgencyID); e == nil {
		t.Fatal("outside scope read money")
	}
}
