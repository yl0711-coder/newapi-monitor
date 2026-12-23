//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestPGReviewCertificatesRejectWholeInstallAtomically(t *testing.T) {
	for _, mode := range []string{"profile", "digest"} {
		t.Run(mode, func(t *testing.T) {
			f, _, _, r := authRolesFixture(t)
			execSQL(t, f.db, "ALTER TABLE site_usage.auth_access_certificates DISABLE TRIGGER auth_certificate_permanent")
			col := "profile_version=2"
			if mode == "digest" {
				col = "definition_digest=decode(repeat('00',32),'hex')"
			}
			execSQL(t, f.db, "UPDATE site_usage.auth_access_certificates SET "+col+" WHERE role_oid=(SELECT role_oid FROM site_usage.auth_access WHERE kind='grant_admin')")
			execSQL(t, f.db, "ALTER TABLE site_usage.auth_access_certificates ENABLE TRIGGER auth_certificate_permanent")
			state := func() string {
				var s string
				reviewOK(t, f.db.QueryRow("SELECT jsonb_build_array((SELECT jsonb_agg(to_jsonb(c) ORDER BY role_oid) FROM site_usage.auth_access_certificates c),(SELECT jsonb_agg(jsonb_build_array(relname,relacl) ORDER BY relname) FROM pg_class WHERE relnamespace='site_usage'::regnamespace),(SELECT jsonb_agg(to_jsonb(a) ORDER BY kind) FROM site_usage.auth_access a))::text").Scan(&s))
				return s
			}
			before := state()
			if e := InstallAuthAccess(context.Background(), f.db, r); !errors.Is(e, ErrAccessBound) {
				t.Fatal(e)
			}
			if state() != before {
				t.Fatal("failed install changed policy")
			}
		})
	}
}
func TestPGReviewDirectoryUnknownMetadataStillProtects(t *testing.T) {
	for _, status := range []string{"accepted", "rejected"} {
		t.Run(status, func(t *testing.T) {
			f, w, l := retentionFixture(t)
			ctx := context.Background()
			seedDirectoryTerminal(t, f, 1, status == "accepted", status == "accepted", status)
			seedDirectoryTerminal(t, f, 2, false, true, "accepted")
			execSQL(t, f.db, "ALTER TABLE site_usage.directory_payload_state DISABLE TRIGGER guard_directory_payload")
			execSQL(t, f.db, "DELETE FROM site_usage.directory_payload_state WHERE seq=1")
			execSQL(t, f.db, "ALTER TABLE site_usage.directory_payload_state ENABLE TRIGGER guard_directory_payload")
			v := VersionRef{Scope: hkScope, Kind: "directory", Term: 1, Sequence: 2}
			if e := w.HoldVersions(ctx, l, []VersionRef{v}, holdSpec()); !errors.Is(e, ErrVersionProtected) {
				t.Fatal(e)
			}
		})
	}
}
func TestPGReviewByteOversizeAdvancesAndStats(t *testing.T) {
	f, w, _ := retentionFixture(t)
	for i := int64(1); i <= 3; i++ {
		seedDirectoryTerminal(t, f, i, false, false, "rejected")
	}
	p, e := w.PlanGC(context.Background(), GCPolicy{"policy", 24 * time.Hour}, GCBudget{MaxObjects: 10, MaxEstimatedBytes: 1})
	reviewOK(t, e)
	if p.Truncated || p.Examined != 3 || p.Eligible != 0 || p.Skipped["object_byte_budget"] != 3 {
		t.Fatal(p)
	}
	p, e = w.PlanGC(context.Background(), GCPolicy{"policy", 24 * time.Hour}, GCBudget{MaxObjects: 10, MaxEstimatedBytes: 6})
	reviewOK(t, e)
	if p.EligibleByKind["directory"] != 3 || p.OldestEligibleAge < 25*time.Hour || p.KnownPayloadBytes != 6 {
		t.Fatal(p)
	}
}
