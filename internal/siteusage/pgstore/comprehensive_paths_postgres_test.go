//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestPGReviewRealOldVersionsWithAuthRows(t *testing.T) {
	steps, e := loadMigrations(migrationFiles)
	if e != nil {
		t.Fatal(e)
	}
	for _, mode := range []string{"v6", "v7", "v7_bad_principal", "v7_bad_grant"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			f := legacyDirectoryFixture(t)
			db := f.db
			v := 7
			if mode == "v6" {
				v = 6
			}
			migrateThrough(t, db, v)
			execSQL(t, db, "INSERT INTO site_usage.sites VALUES('main','Main','main.test',true); INSERT INTO site_usage.origins(site_id,source_epoch,source_ref,state,approval_ref) VALUES('main',1,'main-ref','active','approval'); INSERT INTO site_usage.accounts(site_id,source_epoch,user_id,identity_kind) VALUES('main',1,7,'source')")
			if v == 7 {
				p, g := "P", "G"
				if mode == "v7_bad_principal" {
					p = "P\nbad"
				}
				if mode == "v7_bad_grant" {
					g = "　"
				}
				execSQL(t, db, "INSERT INTO site_usage.auth_principals VALUES('main',1,7,1,true,$1)", p)
				execSQL(t, db, "INSERT INTO site_usage.auth_sessions VALUES('s7',1,7,1,false,clock_timestamp()+interval '1 hour')")
				execSQL(t, db, "INSERT INTO site_usage.auth_grants VALUES(1,7,'aliyun-hk',1,1,true,true,false,clock_timestamp()+interval '1 hour',$1)", g)
			}
			n, e := Migrate(ctx, db)
			var version, num, users int
			if err := db.QueryRow("SELECT max(version),(SELECT count(*) FROM pg_constraint WHERE connamespace='site_usage'::regnamespace AND conname LIKE '%approval_meaningful'),(SELECT count(*) FROM site_usage.accounts WHERE user_id=7) FROM site_usage.schema_migrations").Scan(&version, &num, &users); err != nil {
				t.Fatal(err)
			}
			t.Log(n, e, version, num, users)
			if users != 2 {
				t.Fatal("lost rows")
			}
			if strings.Contains(mode, "bad") {
				if e == nil || n != 0 || version != 7 || num != 0 {
					t.Fatal("failed upgrade not atomic")
				}
			} else {
				if e != nil || n != len(steps)-v || version != len(steps) || num != 2 {
					t.Fatal("upgrade")
				}
				if n, e = Migrate(ctx, db); n != 0 || e != nil {
					t.Fatal(n, e)
				}
				if e = CheckWriterCompatibility(ctx, db); e != nil {
					t.Fatal(e)
				}
			}
			if v == 7 {
				var n int
				if e = db.QueryRow("SELECT count(*) FROM site_usage.auth_sessions WHERE session_id='s7' AND NOT active").Scan(&n); e != nil || n != 1 {
					t.Fatal(n, e)
				}
			}
		})
	}
}
func TestPGReviewMigrationLockTimeoutRetry(t *testing.T) {
	f := legacyDirectoryFixture(t)
	migrateThrough(t, f.db, 5)
	ctx := context.Background()
	tx, e := f.db.BeginTx(ctx, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer func() { _ = tx.Rollback() }()
	if _, e = tx.Exec("LOCK TABLE site_usage.profile_versions IN ROW EXCLUSIVE MODE"); e != nil {
		t.Fatal(e)
	}
	n, e := Migrate(ctx, f.db)
	if e == nil || n != 0 || !strings.Contains(e.Error(), "55P03") {
		t.Fatal(n, e)
	}
	if e = tx.Rollback(); e != nil {
		t.Fatal(e)
	}
	steps, err := loadMigrations(migrationFiles)
	if err != nil {
		t.Fatal(err)
	}
	if n, e = Migrate(ctx, f.db); n != len(steps)-5 || e != nil {
		t.Fatal(n, e)
	}
}
func TestPGReviewAccessApprovalBoundaries(t *testing.T) {
	for _, c := range []struct {
		name, ref string
		good      bool
	}{{"valid256", strings.Repeat("X", 256), true}, {"validUTF8", "审批-123", true}, {"invalid257", strings.Repeat("X", 257), false}, {"empty", "　", false}} {
		t.Run(c.name, func(t *testing.T) {
			f := accessFixture(t, false)
			s := f.spec
			s.ApprovalRef = c.ref
			e := InstallAccess(context.Background(), f.db, s)
			if c.good && e != nil || !c.good && !errors.Is(e, ErrAccessSpec) {
				t.Fatal(e)
			}
			var n int
			if e = f.db.QueryRow("SELECT count(*) FROM site_usage.access_bindings").Scan(&n); e != nil || c.good && n != 5 || !c.good && n != 0 {
				t.Fatal(n, e)
			}
		})
	}
}
