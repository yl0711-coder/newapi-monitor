package source

import (
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	_ "github.com/glebarez/go-sqlite" // Synthetic source fixture only.
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

func TestCurrentAuthorityIsUncachedNamespacedAndRequiresVersion(t *testing.T) {
	db, e := sql.Open("sqlite", filepath.Join(t.TempDir(), "source.sqlite"))
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	if _, e = db.Exec("CREATE TABLE users(id INTEGER PRIMARY KEY,role INTEGER,status INTEGER,auth_version INTEGER,deleted_at TEXT); INSERT INTO users VALUES(101,100,1,7,NULL)"); e != nil {
		t.Fatal(e)
	}
	a := AuthoritySQL{DB: db, Site: "main", Epoch: "e1", Proof: "synthetic-source-proof", Synthetic: true}
	want := ident.Subject{SiteID: "main", SourceEpoch: "e1", UserID: 101}
	q, e := a.Qualify(t.Context(), want)
	if e != nil || q.AuthVersion != 7 || !q.Enabled {
		t.Fatal(e)
	}
	if _, e = db.Exec("UPDATE users SET auth_version=8,status=2"); e != nil {
		t.Fatal(e)
	}
	q, e = a.Qualify(t.Context(), want)
	if e != nil || q.AuthVersion != 8 || q.Enabled {
		t.Fatal("cached source qualification", e)
	}
	wrong := want
	wrong.SourceEpoch = "e2"
	if _, e = a.Qualify(t.Context(), wrong); !errors.Is(e, ident.ErrAuthorityUnavailable) {
		t.Fatal(e)
	}
	if _, e = db.Exec("UPDATE users SET auth_version=0"); e != nil {
		t.Fatal(e)
	}
	if _, e = a.Qualify(t.Context(), want); !errors.Is(e, ident.ErrAuthorityUnavailable) {
		t.Fatal("zero source revision", e)
	}
	if _, e = db.Exec("UPDATE users SET auth_version=8,deleted_at='deleted'"); e != nil {
		t.Fatal(e)
	}
	if _, e = a.Qualify(t.Context(), want); !errors.Is(e, ident.ErrUnauthenticated) {
		t.Fatal("deleted source identity", e)
	}
}

func TestAuthorityConnectionIsExplicitTLSOnlyAndLazy(t *testing.T) {
	for _, dsn := range []string{"", "reader:synthetic-secret@tcp(127.0.0.1:1)/fixture", "reader:synthetic-secret@tcp(127.0.0.1:1)/fixture?tls=skip-verify", "reader:synthetic-secret@tcp(127.0.0.1:1)/fixture?tls=true&multiStatements=true", "reader:synthetic-secret@tcp(127.0.0.1:1)/fixture?tls=true&autocommit=false"} {
		if a, e := OpenAuthority(dsn, "main", "e1", "proof"); e == nil || a != nil {
			t.Fatal("unsafe source configuration")
		}
	}
	a, e := OpenAuthority("reader:synthetic-secret@tcp(127.0.0.1:1)/fixture?tls=true", "main", "e1", "operator-approved-source")
	if e != nil {
		t.Fatal(e)
	}
	defer a.DB.Close()
	if a.DB.Stats().OpenConnections != 0 || a.Synthetic {
		t.Fatal("startup unexpectedly queried source")
	}
}
