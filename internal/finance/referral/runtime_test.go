package referral

import (
	"context"
	"errors"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
	"os"
	"path/filepath"
	"testing"
)

func TestDefaultDisabledDoesNotReadOtherSettingsOrCreateResources(t *testing.T) {
	c, e := ConfigFromEnv(func(k string) string {
		if k != "MONITOR_REFERRAL_ENABLED" {
			t.Fatal("disabled consulted", k)
		}
		return ""
	})
	if e != nil || c.Enabled {
		t.Fatal(c, e)
	}
	c.Store = store.Options{Directory: filepath.Join(t.TempDir(), "never-created"), Environment: "real"}
	r, e := Open(context.Background(), c)
	if e != nil || r != nil {
		t.Fatal(r, e)
	}
	if _, e = os.Stat(c.Store.Directory); !errors.Is(e, os.ErrNotExist) {
		t.Fatal("disabled created directory", e)
	}
	if e = r.Close(); e != nil {
		t.Fatal(e)
	}
}

func TestRealRuntimeRejectsSyntheticAuthorityAndSourceLessRevocationWorks(t *testing.T) {
	o := store.Options{Directory: filepath.Join(t.TempDir(), "real-mode-empty-fixture"), Environment: "real"}
	id, e := store.Initialize(t.Context(), o)
	if e != nil {
		t.Fatal(e)
	}
	o.DatabaseID = id.DatabaseID
	r, e := Open(t.Context(), Config{Enabled: true, Store: o})
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close()
	if e = r.ConfigureStaff(&source.AuthoritySQL{Site: "main", Epoch: "e1", Proof: "fixture", Synthetic: true}, "main", "e1"); e == nil {
		t.Fatal("real mode accepted synthetic source")
	}
	// There is no external authority, but removing an absent session remains safe.
	if e = r.RevokeStaff(t.Context(), "old-monitor-login", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"); e != nil {
		t.Fatal("source-less revocation unavailable", e)
	}
}
func TestEnabledDoesNotInstallOrFallback(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "missing")
	env := map[string]string{"MONITOR_REFERRAL_ENABLED": "true", "MONITOR_REFERRAL_DIRECTORY": dir, "MONITOR_REFERRAL_ENVIRONMENT": "synthetic", "MONITOR_REFERRAL_DATABASE_ID": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
	c, e := ConfigFromEnv(func(k string) string { return env[k] })
	if e != nil {
		t.Fatal(e)
	}
	if r, e := Open(context.Background(), c); e == nil || r != nil {
		t.Fatal("missing installed implicitly")
	}
	if _, e = os.Stat(dir); !errors.Is(e, os.ErrNotExist) {
		t.Fatal(e)
	}
	if _, e = ConfigFromEnv(func(string) string { return "maybe" }); !errors.Is(e, store.ErrInvalid) {
		t.Fatal(e)
	}
}

func TestStaffSourceDefaultsToMonitorReplica(t *testing.T) {
	const replica, separate = "reader:synthetic@tcp(replica:3306)/fixture?parseTime=true&readTimeout=20s&timeout=8s&tls=true&writeTimeout=20s", "other:synthetic@tcp(source:3306)/fixture?tls=true"
	for _, c := range []struct{ name, site, authority, want string }{
		{"replica reused", "main", "", replica}, {"separate source wins", "main", separate, separate}, {"staff not configured", "", "", ""},
	} {
		env := map[string]string{"MONITOR_REFERRAL_ENABLED": "true", "NEWAPI_LOG_DSN": replica, "MONITOR_REFERRAL_SOURCE_SITE": c.site, "MONITOR_REFERRAL_AUTHORITY_DSN": c.authority}
		got, e := ConfigFromEnv(func(k string) string { return env[k] })
		if e != nil || got.AuthorityDSN != c.want {
			t.Fatal(c.name, "wrong staff source", e)
		}
	}
	a, e := source.OpenAuthority(replica, "main", "e1", "fixture")
	if e != nil {
		t.Fatal("Monitor connection settings rejected", e)
	}
	_ = a.DB.Close()
}
