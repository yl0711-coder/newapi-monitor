package store

import (
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

func managementSave(t *testing.T, f *contractFixture, in ManagementAgencySave) Outcome {
	t.Helper()
	out, e := f.contracts.SaveManagementAgency(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), in)
	if e != nil {
		t.Fatal(e)
	}
	return out
}
func TestManagementFourFieldsPersistAndDoNotGrantFinancialAccess(t *testing.T) {
	f := contractFixtureAgencies(t, false, ident.Grant)
	in := ManagementAgencySave{Key: "new", Name: "合作代理", Method: "profit", RateBPS: 2500}
	out := managementSave(t, f, in)
	got, e := f.contracts.ManagementCatalog(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read))
	if e != nil {
		t.Fatal(e)
	}
	var found *ManagementAgency
	for i := range got.Agencies {
		if got.Agencies[i].ID == out.Resource {
			found = &got.Agencies[i]
		}
	}
	if found == nil || found.Name != in.Name || found.Account != "" || found.Method != "profit" || *found.RateBPS != 2500 || found.Revision != 1 {
		t.Fatal(found)
	}
	before := count(t, f.s, "ref_management_change")
	replay := managementSave(t, f, in)
	if !replay.Replayed || replay.Resource != out.Resource || count(t, f.s, "ref_management_change") != before {
		t.Fatal("create replay mutated state")
	}
	in.AgencyID = out.Resource
	in.ExpectedRevision = 1
	in.Key = "edit"
	in.Account = "newapi-partner"
	in.Method = "revenue"
	in.RateBPS = 800
	managementSave(t, f, in)
	if _, e = f.contracts.SaveManagementAgency(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), in); e != nil {
		t.Fatal("same key replay", e)
	}
	in.Key = "stale"
	if _, e = f.contracts.SaveManagementAgency(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), in); !errors.Is(e, ErrConflict) {
		t.Fatal("stale revision accepted", e)
	}
	if e = f.s.Read(bg, func(tx *sql.Tx) error {
		return f.contracts.RequireAgency(bg, tx, f.tokens[101].Token, f.proof(t, 101, ident.Read), ident.Read, out.Resource, false)
	}); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("operational create granted financial scope", e)
	}
	other, e := f.contracts.ManagementCatalog(bg, f.tokens[104].Token, f.proof(t, 104, ident.Read))
	if e != nil || len(other.Agencies) != 0 {
		t.Fatal("creator data crossed scope", e, other)
	}
	if _, e = f.contracts.SaveManagementAgency(bg, f.tokens[104].Token, f.proof(t, 104, ident.Manage), in); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("outsider edited agency", e)
	}
}
func TestManagementOneCustomerOneAgencyCASAndHistory(t *testing.T) {
	f := contractFixtureFor(t)
	a := managementSave(t, f, ManagementAgencySave{Key: "one", Name: "代理甲", Method: "profit", RateBPS: 2500}).Resource
	b := managementSave(t, f, ManagementAgencySave{Key: "two", Name: "代理乙", Method: "revenue", RateBPS: 800}).Resource
	in := ManagementAssociationSave{Key: "link", AgencyID: a, DirectoryEpoch: "dir-one", SnapshotDigest: strings.Repeat("a", 64), GroupID: 17}
	save := func(in ManagementAssociationSave) (Outcome, error) {
		return f.contracts.SaveManagementAssociation(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), in)
	}
	first, e := save(in)
	if e != nil {
		t.Fatal(e)
	}
	replay, e := save(in)
	if e != nil || !replay.Replayed || replay.Resource != first.Resource {
		t.Fatal(e)
	}
	if count(t, f.s, "ref_management_group") != 1 {
		t.Fatal("duplicate customer association")
	}
	in.Key = "move"
	in.AgencyID = b
	in.ExpectedRevision = 1
	if _, e = save(in); e != nil {
		t.Fatal(e)
	}
	got, e := f.contracts.ManagementCatalog(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read))
	if e != nil || len(got.Groups) != 1 || got.Groups[0].AgencyID != b || got.Groups[0].Revision != 2 {
		t.Fatal("not one current association", e, got.Groups)
	}
	in.Key = "old"
	in.AgencyID = a
	if _, e = save(in); !errors.Is(e, ErrConflict) {
		t.Fatal("stale customer save overwritten", e)
	}
	in.Key = "unlink"
	in.AgencyID = ""
	in.ExpectedRevision = 2
	if _, e = save(in); e != nil {
		t.Fatal(e)
	}
	if count(t, f.s, "ref_management_change") != 5 {
		t.Fatal("history lost or stale save wrote history")
	}
	other, e := f.contracts.ManagementCatalog(bg, f.tokens[104].Token, f.proof(t, 104, ident.Read))
	if e != nil || len(other.Groups) != 0 {
		t.Fatal("unlinked group visible to outsider", e)
	}
	if count(t, f.s, "ref_timeline_rev") != 0 || count(t, f.s, "ref_publication_review") != 0 || count(t, f.s, "ref_principal") != 0 {
		t.Fatal("current association created historical entitlement or portal identity")
	}
}
func TestManagementRejectsInvalidAndDuplicateFields(t *testing.T) {
	f := contractFixtureFor(t)
	base := ManagementAgencySave{Key: "base", Name: "代理甲", Account: "partner", Method: "profit", RateBPS: 2500}
	managementSave(t, f, base)
	for _, edit := range []func(*ManagementAgencySave){func(v *ManagementAgencySave) { v.Name = "" }, func(v *ManagementAgencySave) { v.Name = "bad\nname" }, func(v *ManagementAgencySave) { v.RateBPS = -1 }, func(v *ManagementAgencySave) { v.RateBPS = 10100 }, func(v *ManagementAgencySave) { v.RateBPS = 2550 }, func(v *ManagementAgencySave) { v.Login = "partner-one" }, func(v *ManagementAgencySave) { v.Method = "paid" }} {
		in := base
		in.Key = "bad"
		edit(&in)
		if _, e := f.contracts.SaveManagementAgency(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), in); !errors.Is(e, ErrInvalid) {
			t.Fatal("invalid field accepted", e)
		}
	}
	for i, in := range []ManagementAgencySave{base, {Name: "代理乙", Account: "partner", Method: "revenue", RateBPS: 0}} {
		in.Key = []string{"duplicate-name", "duplicate-account"}[i]
		if _, e := f.contracts.SaveManagementAgency(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), in); !errors.Is(e, ErrConflict) {
			t.Fatal("duplicate accepted", e)
		}
	}
	if count(t, f.s, "ref_management_agency") != 1 || count(t, f.s, "ref_management_change") != 1 || count(t, f.s, "ref_agency") != 2 {
		t.Fatal("rejected creates left partial identity/configuration")
	}
}

func TestManagementFailureRollsBackAgencyAndAssociation(t *testing.T) {
	f := contractFixtureFor(t)
	if e := f.s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, `CREATE TRIGGER fail_management_history BEFORE INSERT ON ref_management_change BEGIN SELECT RAISE(ABORT,'injected management history failure'); END`)
		return e
	}); e != nil {
		t.Fatal(e)
	}
	before := count(t, f.s, "ref_agency")
	if _, e := f.contracts.SaveManagementAgency(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), ManagementAgencySave{Key: "fails", Name: "不可残留", Method: "profit", RateBPS: 2500}); e == nil {
		t.Fatal("injected failure ignored")
	}
	if count(t, f.s, "ref_agency") != before || count(t, f.s, "ref_management_agency") != 0 || count(t, f.s, "ref_management_change") != 0 {
		t.Fatal("partial agency saved after rollback")
	}
	if e := f.s.write(bg, func(c *sql.Conn) error { _, e := c.ExecContext(bg, "DROP TRIGGER fail_management_history"); return e }); e != nil {
		t.Fatal(e)
	}
	actor := managementSave(t, f, ManagementAgencySave{Key: "valid", Name: "可关联代理", Method: "revenue", RateBPS: 800}).Resource
	if e := f.s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, `CREATE TRIGGER fail_management_binding BEFORE INSERT ON ref_management_group BEGIN SELECT RAISE(ABORT,'injected association failure'); END`)
		return e
	}); e != nil {
		t.Fatal(e)
	}
	before = count(t, f.s, "ref_management_change")
	if _, e := f.contracts.SaveManagementAssociation(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), ManagementAssociationSave{Key: "fails-binding", AgencyID: actor, DirectoryEpoch: "directory", SnapshotDigest: strings.Repeat("a", 64), GroupID: 17}); e == nil {
		t.Fatal("injected association failure ignored")
	}
	if count(t, f.s, "ref_management_group") != 0 || count(t, f.s, "ref_management_change") != before {
		t.Fatal("partial association or history saved after failure")
	}
}

func TestManagementIncomePreservesRefundScopeAndMonthlySource(t *testing.T) {
	f := contractFixtureFor(t)
	batch := consumptionSourceVariant(t, f.s, "e1", true)
	got, e := f.contracts.ManagementIncome(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), strings.Repeat("b", 32), batch, "2026-11", []int64{1, 2, 777})
	if e != nil || got[1].Revenue != 292000000 || got[2].Revenue != 200000000 || len(got) != 2 {
		t.Fatal("refund/subscription/unknown attribution changed", got, e)
	}
	if _, ok := got[777]; ok {
		t.Fatal("missing account fabricated as zero")
	}
	if _, e = f.contracts.ManagementIncome(bg, f.tokens[104].Token, f.proof(t, 104, ident.Read), strings.Repeat("b", 32), batch, "2026-11", []int64{1}); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("source income crossed staff scope", e)
	}
	if _, e = f.contracts.ManagementIncome(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), strings.Repeat("b", 32), batch, "2026-12", []int64{1}); !errors.Is(e, ErrNotFound) {
		t.Fatal("wrong month source accepted", e)
	}
}
func TestManagementSeventeenUpgradePreservesContractAndRollback(t *testing.T) {
	for _, fail := range []bool{false, true} {
		o := versionSixteenWithAssignment(t)
		db, e := openDB(bg, filepath.Join(o.Directory, "referral.sqlite"), false)
		if e != nil {
			t.Fatal(e)
		}
		c, e := db.Conn(bg)
		if e != nil {
			t.Fatal(e)
		}
		e = upgradeStep(bg, c, 17, revenueMethodSQL, Identity{DatabaseID: o.DatabaseID}, o.Environment)
		_ = c.Close()
		_ = db.Close()
		if e != nil {
			t.Fatal(e)
		}
		original := managementConfigSQL
		if fail {
			managementConfigSQL += "\nINVALID MANAGEMENT SQL;"
		}
		result, e := Upgrade(bg, o, filepath.Join(t.TempDir(), "upgrade-backup"))
		managementConfigSQL = original
		if fail {
			if e == nil {
				t.Fatal("migration failure ignored")
			}
			db, e = openDB(bg, filepath.Join(o.Directory, "referral.sqlite"), true)
			if e != nil {
				t.Fatal(e)
			}
			var version int
			_ = db.QueryRow("PRAGMA user_version").Scan(&version)
			_ = db.Close()
			if version != 17 {
				t.Fatal("migration not rolled back", version)
			}
			result, e = Upgrade(bg, o, filepath.Join(t.TempDir(), "retry-backup"))
		}
		if e != nil || result.FromVersion != 17 || result.ToVersion != SchemaVersion || result.BackupPath == "" {
			t.Fatal(result, e)
		}
		s, e := Open(bg, o)
		if e != nil {
			t.Fatal(e)
		}
		var count int
		e = s.reader.QueryRow("SELECT count(*) FROM ref_assignment_condition WHERE renumber_ref='old-renumber' AND renewal_ref='old-renewal'").Scan(&count)
		_ = s.Close()
		if e != nil || count != 1 {
			t.Fatal("old contract changed", e, count)
		}
	}
}
