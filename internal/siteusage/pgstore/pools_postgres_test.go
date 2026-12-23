//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"net/url"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

func TestPGPoolsKeepRealCredentialsSeparate(t *testing.T) {
	f := accessFixture(t, true)
	for _, role := range []string{f.spec.Writer, f.spec.Report, f.spec.Ops} {
		reviewOK(t, f.client(t, role).Close())
	}
	// Parse only the synthetic DSN already validated by accessFixture. Never
	// accept an environment-provided application DSN in this test.
	plan := PoolPlan{Scope: hkScope, ImportEnabled: true, ViewEnabled: true}
	for _, role := range []string{f.spec.Writer, f.spec.Report, f.spec.Ops} {
		u, e := url.Parse(os.Getenv("SITE_USAGE_TEST_DSN"))
		reviewOK(t, e)
		u.User = url.UserPassword(role+"_login", "p02-local-service")
		config, e := pgx.ParseConfig(u.String())
		reviewOK(t, e)
		c := stdlib.GetConnector(*config)
		if role == f.spec.Writer {
			plan.Writer = c
		} else {
			plan.Readers = append(plan.Readers, ReadPoolPlan{role, 1, c})
		}
	}
	pools, e := OpenPools(plan)
	reviewOK(t, e)
	defer pools.Close()
	w, e := pools.WriterDB()
	reviewOK(t, e)
	var who string
	reviewOK(t, w.QueryRowContext(context.Background(), "SELECT current_user").Scan(&who))
	if who != f.spec.Writer+"_login" {
		t.Fatal(who)
	}
	for _, role := range []string{f.spec.Report, f.spec.Ops} {
		db, e := pools.ReadDB(role)
		reviewOK(t, e)
		reviewOK(t, db.QueryRowContext(context.Background(), "SELECT current_user").Scan(&who))
		if who != role+"_login" {
			t.Fatal(who)
		}
		if _, e = ReadScopeStatus(context.Background(), db, hkScope); e != nil {
			t.Fatal(e)
		}
		if _, e = db.ExecContext(context.Background(), "UPDATE site_usage.accounts SET user_id=user_id"); e == nil {
			t.Fatal("reader wrote business data")
		}
	}
}
