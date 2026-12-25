package store

import (
	"path/filepath"
	"strings"
	"testing"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/terms"
)

func TestRevenueMethodKnownUnknownAndNoCashDependency(t *testing.T) {
	for _, known := range []bool{true, false} {
		f, org, batch := trialFixture(t, known)
		trialDefault(t, f, 0, 800, terms.Revenue)
		v := trialRun(t, f, trialRequest(org.OrganizationID), batch)
		if v.Method != "revenue" || v.Algorithm != revenueTrialAlgorithm || v.Status != "reference_only" || v.CommissionFen == nil || *v.CommissionFen != 3840 {
			t.Fatal("net consumption commission", v)
		}
		if !known && (v.CostMicro != nil || v.ProfitMicro != nil || v.RetainedMicro != nil || v.Reason != "cost_unknown") {
			t.Fatal("unknown cost fabricated", v)
		}
		if known && (*v.CostMicro != 160000000 || *v.ProfitMicro != 320000000 || *v.RetainedMicro != 281600000) {
			t.Fatal("revenue-based retention", v)
		}
	}
}

func TestRevenueOrganizationOverrideAndRefundPolicy(t *testing.T) {
	t.Run("organization-override", func(t *testing.T) {
		f, org, batch := trialFixture(t, true)
		trialDefault(t, f, 0, 2000, terms.Profit)
		over := f.proposal(t, timelineInput(TimelineTarget{Kind: terms.Override, OrganizationID: org.OrganizationID, AgencyID: strings.Repeat("b", 32)}, org, "revenue-override", 0, []terms.Interval{{From: termDay(t, "2026-11-01"), Until: termDay(t, "2026-12-01"), Method: terms.Revenue, RateBPS: 800, PolicyRef: "synthetic-net-consumption-policy", AgreementRef: "synthetic-organization-agreement"}}))
		f.approve(t, over.ID)
		f.activate(t, over.ID)
		v := trialRun(t, f, trialRequest(org.OrganizationID), batch)
		if v.Method != "revenue" || v.CommissionFen == nil || *v.CommissionFen != 3840 || v.AgreementRef != "synthetic-organization-agreement" || *v.RateBPS != 800 {
			t.Fatal("organization override did not replace default method/rate", v)
		}
	})
	t.Run("negative-net-revenue", func(t *testing.T) {
		f := contractFixtureAgencies(t, false, ident.Prepare)
		org := f.observe(t, 17, 0, "合成退款客户", []int64{1, 2})
		consumptionHistories(t, f, org, "ready")
		data := "customer_id,customer,user_id,sales_group,upstream,channel_id,revenue_cny,cost_cny,cost_kind,source,estimate_reason\n" +
			"one,客户,1,g,u,1,-20.000000,0.000000,agreed_allocation,usage,\n"
		batch := consumptionSourceText(t, f.s, "e1", data)
		trialDefault(t, f, 0, 800, terms.Revenue)
		v := trialRun(t, f, trialRequest(org.OrganizationID), batch)
		if v.Status != "pending" || v.Reason != "refund_policy_unconfigured" || v.CommissionFen != nil || v.Consumption.UsageMicro == nil || *v.Consumption.UsageMicro != -20000000 {
			t.Fatal("unapproved refund clawback policy fabricated", v)
		}
	})
}

func versionSixteenWithAssignment(t *testing.T) Options {
	t.Helper()
	o := versionOne(t)
	db, err := openDB(bg, filepath.Join(o.Directory, "referral.sqlite"), false)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	c, err := db.Conn(bg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for i, script := range migrationScripts()[1:16] {
		if err = upgradeStep(bg, c, i+2, script, Identity{DatabaseID: o.DatabaseID}, o.Environment); err != nil {
			t.Fatal(err)
		}
	}
	from, to := termDay(t, "2026-11-01"), termDay(t, "2026-12-01")
	if _, err = c.ExecContext(bg, "BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	defer rollbackConnection(c)
	staff, agency, org, scope, rev := strings.Repeat("c", 32), strings.Repeat("b", 32), strings.Repeat("d", 32), strings.Repeat("e", 32), strings.Repeat("f", 32)
	for _, step := range []struct {
		query string
		args  []any
	}{
		{"INSERT INTO ref_agency VALUES(?,'old partner',1,1)", []any{agency}},
		{"INSERT INTO ref_staff VALUES(?,'main','e1',101,'old-person',1,1,1)", []any{staff}},
		{"INSERT INTO ref_grant_rev VALUES(?,1,3,'old-scope','fixture','legacy16')", []any{staff}},
		{"INSERT INTO ref_org VALUES(?,'old-dir',17,'old organization',?,'old-evidence',?,1)", []any{org, digest("old-dir"), staff}},
		{"INSERT INTO ref_timeline_key VALUES(?,'assignment','main','e1',0,?,NULL)", []any{scope, org}},
		{"INSERT INTO ref_timeline_rev VALUES(?,?,'assignment','main','e1',1,0,NULL,?,'old-person','old-evidence','old-reason',1,?,0)", []any{rev, scope, staff, digest("old-payload")}},
		{"INSERT INTO ref_timeline_interval VALUES(?,'assignment','main','e1',?,?,NULL,?,NULL,NULL,NULL,'old-contract')", []any{rev, from, to, agency}},
		{"INSERT INTO ref_assignment_condition VALUES(?,?,'old-renumber','old-renewal')", []any{rev, from}},
		{"UPDATE ref_timeline_rev SET sealed=1 WHERE id=?", []any{rev}},
	} {
		if _, err = c.ExecContext(bg, step.query, step.args...); err != nil {
			t.Fatal(step.query, err)
		}
	}
	if _, err = c.ExecContext(bg, "COMMIT"); err != nil {
		t.Fatal(err)
	}
	return o
}

func TestRevenueMigrationPreservesOldAssignmentAndRollsBack(t *testing.T) {
	for _, fail := range []bool{false, true} {
		o := versionSixteenWithAssignment(t)
		original := revenueMethodSQL
		if fail {
			revenueMethodSQL += "; INVALID REVENUE MIGRATION"
		}
		result, err := Upgrade(bg, o, filepath.Join(t.TempDir(), "backups"))
		revenueMethodSQL = original
		if fail {
			if err == nil || result.BackupPath == "" {
				t.Fatal("injected migration failure ignored")
			}
			db, e := openDB(bg, filepath.Join(o.Directory, "referral.sqlite"), true)
			if e != nil {
				t.Fatal(e)
			}
			var version, count int
			e = db.QueryRow("PRAGMA user_version").Scan(&version)
			if e == nil {
				e = db.QueryRow("SELECT count(*) FROM ref_assignment_condition WHERE renumber_ref='old-renumber' AND renewal_ref='old-renewal'").Scan(&count)
			}
			db.Close()
			if e != nil || version != 16 || count != 1 {
				t.Fatal("old16 not restored", version, count, e)
			}
			result, err = Upgrade(bg, o, filepath.Join(t.TempDir(), "retry-backups"))
		}
		if err != nil || result.FromVersion != 16 || result.ToVersion != SchemaVersion {
			t.Fatal(result, err)
		}
		s, e := Open(bg, o)
		if e != nil {
			t.Fatal(e)
		}
		var n int
		e = s.reader.QueryRow("SELECT count(*) FROM ref_timeline_interval i JOIN ref_assignment_condition c ON c.revision_id=i.revision_id AND c.from_at=i.from_at WHERE c.renumber_ref='old-renumber' AND c.renewal_ref='old-renewal' AND i.agreement_ref='old-contract'").Scan(&n)
		if e != nil || n != 1 {
			t.Fatal("old assignment changed", n, e)
		}
		rows, e := s.reader.Query("PRAGMA foreign_key_check")
		if e != nil {
			t.Fatal(e)
		}
		has := rows.Next()
		rows.Close()
		if has {
			t.Fatal("migration left broken foreign keys")
		}
		s.Close()
	}
}
