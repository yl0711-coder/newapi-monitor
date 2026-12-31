//go:build unix

package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
)

type admissionFixture struct {
	s  *Store
	o  Options
	a  *recon.Archive
	p  recon.Permit
	b  SourceBinding
	in ImportAdmission
	id string
}

func realAdmissionFixture(t *testing.T, rows int) *admissionFixture {
	t.Helper()
	o := Options{Directory: filepath.Join(t.TempDir(), "real-mode-synthetic-fixture"), Environment: "real"}
	id, err := Initialize(bg, o)
	if err != nil {
		t.Fatal(err)
	}
	o.DatabaseID = id.DatabaseID
	s, err := Open(bg, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if e := s.Close(); e != nil {
			t.Error(e)
		}
	})
	if _, err = s.Execute(bg, command("seed-real-test-agency"), func(c *sql.Conn) (string, error) {
		_, e := c.ExecContext(bg, "INSERT INTO ref_agency VALUES(?,'synthetic fixture',1,1)", strings.Repeat("b", 32))
		return "fixture-agency", e
	}); err != nil {
		t.Fatal(err)
	}
	a, p, receipt := dailyOriginal(t, rows)
	rr, _, err := a.ReadDaily(bg, receipt)
	if err != nil {
		t.Fatal(err)
	}
	r, err := s.Recovery(bg)
	if err != nil {
		t.Fatal(err)
	}
	from, to, err := admissionBounds(p)
	if err != nil {
		t.Fatal(err)
	}
	b := SourceBinding{Schema: "referral-source-binding/1", DatabaseID: o.DatabaseID, RecoveryID: r.Incarnation, SiteID: p.SiteID, SourceEpoch: p.SourceEpoch, NamespaceProof: p.NamespaceProof, LocatorSHA256: digest("synthetic-location-not-production"), EvidenceRef: "synthetic-independent-source-proof", ApprovedBy: "fixture-source-owner", HistoryFrom: from, HistoryUntil: to}
	bound, err := s.RegisterSourceBinding(bg, "fixture-operator", "register", "synthetic evidence only", b)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().Unix()
	in := ImportAdmission{Schema: "referral-import-admission/1", DatabaseID: o.DatabaseID, RecoveryID: r.Incarnation, BindingID: bound.Resource, AgencyID: strings.Repeat("b", 32), PersonID: "fixture-preparer", ApprovalRef: "fixture-approved-internal-only", ApprovedBy: "fixture-business-owner", ReceiptID: receipt, EvidenceSHA256: rr.EvidenceSHA256, Permit: p, ValidFrom: now - 60, ValidUntil: now + 3600}
	return &admissionFixture{s: s, o: o, a: a, p: p, b: b, in: in}
}

func (f *admissionFixture) install(t *testing.T) {
	t.Helper()
	out, err := f.s.InstallImportAdmission(bg, "fixture-operator", "admit", "fixture approval; no real data", f.in)
	if err != nil {
		t.Fatal(err)
	}
	f.id = out.Resource
}
func allowedImport(context.Context) (func(*sql.Conn) error, error) {
	return func(*sql.Conn) error { return nil }, nil
}
func (f *admissionFixture) lease(t *testing.T) Lease {
	t.Helper()
	out, err := f.s.EnqueueApprovedDaily(bg, f.in.PersonID, "enqueue", "fixture internal import", f.id, allowedImport)
	if err != nil {
		t.Fatal(err)
	}
	l, err := f.s.ClaimRecon(bg, out.Resource, "approved-daily-worker", DailyJobInput(f.p, f.in.ReceiptID))
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestRealAdmissionChunkedImportReplayAndReopen(t *testing.T) {
	f := realAdmissionFixture(t, 501)
	f.install(t)
	l := f.lease(t)
	out, err := f.s.ImportDailyApproved(bg, f.a, f.id, l, allowedImport)
	if err != nil || out.Replayed {
		t.Fatal(out, err)
	}
	_, want, err := f.a.ReadDaily(bg, f.in.ReceiptID)
	if err != nil {
		t.Fatal(err)
	}
	got, err := f.s.DailySnapshot(bg, f.in.ReceiptID)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatal("real-mode fixture differs", err)
	}
	out, err = f.s.ImportDailyApproved(bg, f.a, f.id, l, allowedImport)
	if err != nil || !out.Replayed || count(t, f.s, "ref_day_head") != 1 || count(t, f.s, "ref_day_fact") != 502 {
		t.Fatal(out, err)
	}
	if _, err = f.s.ImportDailySynthetic(bg, f.a, f.p, f.in.ReceiptID, l, 0, allowedImport); !errors.Is(err, ErrInvalid) {
		t.Fatal("synthetic entry admitted real store", err)
	}
	if err = f.s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := Open(bg, f.o)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	got, err = s.DailySnapshot(bg, f.in.ReceiptID)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatal("accepted data lost", err)
	}
}

func TestSourceBindingCannotChangeReuseOrRevive(t *testing.T) {
	f := realAdmissionFixture(t, 0)
	changed := f.b
	changed.LocatorSHA256 = digest("different-instance")
	if _, err := f.s.RegisterSourceBinding(bg, "op", "change", "must refuse", changed); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if _, err := f.s.RevokeSourceAdmission(bg, "op", "revoke", "source proof revoked", f.in.BindingID, "fixture-revocation", true); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.RegisterSourceBinding(bg, "fixture-operator", "register", "synthetic evidence only", f.b); !errors.Is(err, ident.ErrForbidden) {
		t.Fatal("replay ignored revocation", err)
	}
	if _, err := f.s.InstallImportAdmission(bg, "op", "new-admission", "must refuse", f.in); !errors.Is(err, ident.ErrForbidden) {
		t.Fatal("revoked source adopted", err)
	}
	for _, table := range []string{"ref_source_binding", "ref_source_binding_revocation"} {
		if err := f.s.write(bg, func(c *sql.Conn) error { _, err := c.ExecContext(bg, "DELETE FROM "+table); return err }); err == nil {
			t.Fatal("mutable source proof", table)
		}
	}
}

func TestRealAdmissionRejectsWrongIdentityScopeAndConsent(t *testing.T) {
	f := realAdmissionFixture(t, 0)
	cases := map[string]func(*ImportAdmission){
		"wrong-db":         func(v *ImportAdmission) { v.DatabaseID = strings.Repeat("e", 32) },
		"wrong-recovery":   func(v *ImportAdmission) { v.RecoveryID = strings.Repeat("e", 32) },
		"wrong-site":       func(v *ImportAdmission) { v.Permit.SiteID = "other-site" },
		"wrong-epoch":      func(v *ImportAdmission) { v.Permit.SourceEpoch = "other-epoch" },
		"wrong-proof":      func(v *ImportAdmission) { v.Permit.NamespaceProof = "unproven" },
		"missing-evidence": func(v *ImportAdmission) { v.EvidenceSHA256 = "" },
		"missing-builder":  func(v *ImportAdmission) { v.Permit.ProducerBuild = "" },
		"legacy-fixed":     func(v *ImportAdmission) { v.Permit.Sequence = 2 },
		"expired":          func(v *ImportAdmission) { v.ValidUntil = time.Now().Unix() - 1; v.ValidFrom = v.ValidUntil - 1 },
		"self-approved":    func(v *ImportAdmission) { v.ApprovedBy = v.PersonID },
		"empty-person":     func(v *ImportAdmission) { v.PersonID = "" },
		"missing-approval": func(v *ImportAdmission) { v.ApprovalRef = "" },
		"head-overflow":    func(v *ImportAdmission) { v.ExpectedRevision = 9223372036854775807 },
	}
	for name, edit := range cases {
		t.Run(name, func(t *testing.T) {
			v := f.in
			edit(&v)
			if _, err := f.s.InstallImportAdmission(bg, "op", name, "refuse invalid scope", v); err == nil {
				t.Fatal("accepted", name)
			}
			if count(t, f.s, "ref_import_admission") != 0 {
				t.Fatal("partial approval")
			}
		})
	}
	t.Run("insufficient-history", func(t *testing.T) {
		b := f.b
		b.SiteID = "narrow"
		b.HistoryFrom++
		out, err := f.s.RegisterSourceBinding(bg, "op", "narrow", "fixture narrow namespace", b)
		if err != nil {
			t.Fatal(err)
		}
		v := f.in
		v.BindingID = out.Resource
		v.Permit.SiteID = b.SiteID
		if _, err = f.s.InstallImportAdmission(bg, "op", "narrow-admit", "must refuse partial month", v); !errors.Is(err, ErrIdentity) {
			t.Fatal(err)
		}
	})
}

func TestRealAdmissionRevocationDuringStagingNeverAccepts(t *testing.T) {
	for _, source := range []bool{false, true} {
		t.Run(map[bool]string{false: "one-admission", true: "whole-source"}[source], func(t *testing.T) {
			f := realAdmissionFixture(t, 501)
			f.install(t)
			l := f.lease(t)
			calls := 0
			authorize := func(context.Context) (func(*sql.Conn) error, error) {
				calls++
				if calls == 2 {
					id := f.id
					if source {
						id = f.in.BindingID
					}
					if _, err := f.s.RevokeSourceAdmission(bg, "op", "revoke-midway", "stop internal fixture", id, "fixture-withdrawal", source); err != nil {
						t.Fatal(err)
					}
				}
				return func(*sql.Conn) error { return nil }, nil
			}
			if _, err := f.s.ImportDailyApproved(bg, f.a, f.id, l, authorize); !errors.Is(err, ident.ErrForbidden) {
				t.Fatal(err)
			}
			if count(t, f.s, "ref_day_acceptance") != 0 || count(t, f.s, "ref_day_head") != 0 {
				t.Fatal("partially accepted")
			}
			if _, err := f.s.DailySnapshot(bg, f.in.ReceiptID); !errors.Is(err, ErrNotFound) {
				t.Fatal("incomplete facts visible", err)
			}
			if _, err := f.s.EnqueueApprovedDaily(bg, f.in.PersonID, "enqueue", "fixture internal import", f.id, allowedImport); !errors.Is(err, ident.ErrForbidden) {
				t.Fatal("dedup revived revoked permission", err)
			}
		})
	}
}

func TestRealAdmissionArchiveVersionAndJobBinding(t *testing.T) {
	t.Run("different-original-digest", func(t *testing.T) {
		f := realAdmissionFixture(t, 0)
		f.in.EvidenceSHA256 = digest("other-artifact")
		f.install(t)
		l := f.lease(t)
		if _, err := f.s.ImportDailyApproved(bg, f.a, f.id, l, allowedImport); !errors.Is(err, ErrIdentity) {
			t.Fatal(err)
		}
		if count(t, f.s, "ref_day_batch") != 0 {
			t.Fatal("bad source staged")
		}
	})
	t.Run("unadmitted-job", func(t *testing.T) {
		f := realAdmissionFixture(t, 0)
		f.install(t)
		job, err := f.s.Enqueue(bg, "fixture", "raw-enqueue", "fixture", DailyJobInput(f.p, f.in.ReceiptID))
		if err != nil {
			t.Fatal(err)
		}
		l, err := f.s.ClaimRecon(bg, job.Resource, "worker", DailyJobInput(f.p, f.in.ReceiptID))
		if err != nil {
			t.Fatal(err)
		}
		if _, err = f.s.ImportDailyApproved(bg, f.a, f.id, l, allowedImport); !errors.Is(err, ErrConflict) {
			t.Fatal(err)
		}
		if count(t, f.s, "ref_day_batch") != 0 {
			t.Fatal("unadmitted job staged")
		}
	})
	t.Run("authorization-mandatory", func(t *testing.T) {
		f := realAdmissionFixture(t, 0)
		f.install(t)
		if _, err := f.s.EnqueueApprovedDaily(bg, "op", "no-auth", "must refuse", f.id, nil); !errors.Is(err, ErrInvalid) {
			t.Fatal(err)
		}
		if count(t, f.s, "ref_job") != 0 {
			t.Fatal("unauthorized job")
		}
	})
}

func TestRealAdmissionCommitFailureAndRecoveryFence(t *testing.T) {
	f := realAdmissionFixture(t, 0)
	f.install(t)
	l := f.lease(t)
	if err := f.s.write(bg, func(c *sql.Conn) error {
		_, err := c.ExecContext(bg, "CREATE TRIGGER fail_real_accept BEFORE INSERT ON ref_day_acceptance BEGIN SELECT RAISE(ABORT,'fixture'); END")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.ImportDailyApproved(bg, f.a, f.id, l, allowedImport); err == nil {
		t.Fatal("injected failure missed")
	}
	if count(t, f.s, "ref_day_head") != 0 || count(t, f.s, "ref_day_acceptance") != 0 {
		t.Fatal("acceptance not atomic")
	}
	if err := f.s.write(bg, func(c *sql.Conn) error { _, err := c.ExecContext(bg, "DROP TRIGGER fail_real_accept"); return err }); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.ImportDailyApproved(bg, f.a, f.id, l, allowedImport); err != nil {
		t.Fatal("failed import cannot resume", err)
	}
	r, err := f.s.Recovery(bg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.s.BeginRecovery(bg, "op", "restore", "fixture restore", RecoveryRequest{ExpectedIncarnation: r.Incarnation, ExpectedEpoch: r.Epoch, EvidenceRef: "restore-proof"}); err != nil {
		t.Fatal(err)
	}
	next, err := f.s.Recovery(bg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.s.CompleteRecovery(bg, "op", "clear", "fixture restore reviewed", RecoveryClearance{ExpectedIncarnation: next.Incarnation, ExpectedEpoch: next.Epoch, DataProof: "data", AccessProof: "access", InFlightProof: "jobs"}); err != nil {
		t.Fatal(err)
	}
	if _, err = f.s.ImportAdmission(bg, f.id); !errors.Is(err, ident.ErrForbidden) {
		t.Fatal("old consent survived restore", err)
	}
}

func TestSourceAdmissionManifestPrivatePinnedAndStrict(t *testing.T) {
	f := realAdmissionFixture(t, 0)
	raw, err := json.Marshal(f.b)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "binding.json")
	if err = os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	got, err := LoadSourceBinding(path, digest(string(raw)))
	if err != nil || got != f.b {
		t.Fatal(err)
	}
	cases := [][]byte{append([]byte(`{"Schema":"referral-source-binding/1",`), raw[1:]...), append(raw, []byte("{}")...), append([]byte(`{"unknown":1,`), raw[1:]...), {0xff}}
	for _, bad := range cases {
		if err = os.WriteFile(path, bad, 0600); err != nil {
			t.Fatal(err)
		}
		if _, err = LoadSourceBinding(path, digest(string(bad))); err == nil {
			t.Fatal("non-strict manifest")
		}
	}
	if err = os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = LoadSourceBinding(path, strings.Repeat("0", 64)); err == nil {
		t.Fatal("wrong independent pin")
	}
	if err = os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err = LoadSourceBinding(path, digest(string(raw))); err == nil {
		t.Fatal("public manifest")
	}
}

func TestVersion15To16AdmissionMigrationAtomicAndExplicit(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "preserves-original", true: "failure-rolls-back"}[fail], func(t *testing.T) {
			o := Options{Directory: filepath.Join(t.TempDir(), "old-real-fixture"), Environment: "real", DatabaseID: strings.Repeat("a", 32)}
			if _, err := checkOptions(o, true); err != nil {
				t.Fatal(err)
			}
			file, err := privateFile(filepath.Join(o.Directory, "referral.sqlite"), os.O_CREATE|os.O_EXCL|os.O_RDWR)
			if err != nil {
				t.Fatal(err)
			}
			if err = file.Close(); err != nil {
				t.Fatal(err)
			}
			db, err := openDB(bg, filepath.Join(o.Directory, "referral.sqlite"), false)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = db.Exec("PRAGMA journal_mode=WAL"); err != nil {
				t.Fatal(err)
			}
			c, err := db.Conn(bg)
			if err != nil {
				t.Fatal(err)
			}
			for i, script := range migrationScripts()[:15] {
				if err = upgradeStep(bg, c, i+1, script, Identity{DatabaseID: o.DatabaseID}, o.Environment); err != nil {
					t.Fatal(err)
				}
			}
			if _, err = c.ExecContext(bg, "INSERT INTO ref_engine_lock VALUES('main','e1','2026-11','legacy','fixture-proof',1)"); err != nil {
				t.Fatal(err)
			}
			if err = c.Close(); err != nil {
				t.Fatal(err)
			}
			if err = db.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err = Open(bg, o); !errors.Is(err, ErrSchema) {
				t.Fatal("implicit upgrade", err)
			}
			original := sourceAdmissionSQL
			if fail {
				sourceAdmissionSQL += "; INVALID MIGRATION;"
			}
			result, err := Upgrade(bg, o, filepath.Join(t.TempDir(), "backups"))
			sourceAdmissionSQL = original
			if result.BackupPath == "" {
				t.Fatal("no prior backup", err)
			}
			if fail {
				if err == nil {
					t.Fatal("injected failure missed")
				}
				old, e := openDB(bg, filepath.Join(o.Directory, "referral.sqlite"), true)
				if e != nil {
					t.Fatal(e)
				}
				var version, tables int
				if e = old.QueryRow("PRAGMA user_version").Scan(&version); e != nil {
					t.Fatal(e)
				}
				if e = old.QueryRow("SELECT count(*) FROM sqlite_master WHERE name='ref_source_binding'").Scan(&tables); e != nil {
					t.Fatal(e)
				}
				if e = old.Close(); e != nil {
					t.Fatal(e)
				}
				if version != 15 || tables != 0 {
					t.Fatal("partial migration", version, tables)
				}
				result, err = Upgrade(bg, o, filepath.Join(t.TempDir(), "retry-backups"))
			}
			if err != nil || result.FromVersion != 15 || result.ToVersion != SchemaVersion {
				t.Fatal(result, err)
			}
			s, e := Open(bg, o)
			if e != nil {
				t.Fatal(e)
			}
			defer s.Close()
			if count(t, s, "ref_engine_lock") != 1 || count(t, s, "ref_source_binding") != 0 {
				t.Fatal("original data changed or inferred binding")
			}
			backup, e := openDB(bg, result.BackupPath, true)
			if e != nil {
				t.Fatal(e)
			}
			defer backup.Close()
			var version int
			if e = backup.QueryRow("PRAGMA user_version").Scan(&version); e != nil || version != 15 {
				t.Fatal("backup not old version", version, e)
			}
		})
	}
}
