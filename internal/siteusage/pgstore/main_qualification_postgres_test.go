//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"errors"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"testing"
)

func TestPGMainQualificationRequiresVersionAndRejectsOldBinding(t *testing.T) {
	_, b, _ := authFixture(t)
	db := syntheticDB(t)
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	execSQL(t, db, "CREATE TEMP TABLE users(id bigint,role integer,status integer,deleted_at timestamptz,auth_version bigint);INSERT INTO users VALUES(7,10,1,NULL,1)")
	a := MainSQLIdentity{DB: db, Epoch: 1, Dialect: "postgres"}
	ctx := context.Background()
	q, e := a.ReadMainQualification(ctx, b.Subject)
	if e != nil {
		t.Fatal(e)
	}
	credential := su.MainCredential{Subject: b.Subject, SourceRevision: q.SourceRevision}
	if e = su.CheckMainQualification(credential, q, 10); e != nil {
		t.Fatal(e)
	}
	execSQL(t, db, "UPDATE users SET role=1,auth_version=2")
	execSQL(t, db, "UPDATE users SET role=10,auth_version=3")
	q, e = a.ReadMainQualification(ctx, b.Subject)
	if e != nil {
		t.Fatal(e)
	}
	if e = su.CheckMainQualification(credential, q, 10); !errors.Is(e, su.ErrUnauthenticated) {
		t.Fatal(e)
	}
	if e = su.CheckMainQualification(su.MainCredential{Subject: b.Subject, SourceRevision: 3}, q, 10); e != nil {
		t.Fatal(e)
	}
	execSQL(t, db, "UPDATE users SET deleted_at=clock_timestamp(),auth_version=4")
	if _, e = a.ReadMainQualification(ctx, b.Subject); !errors.Is(e, su.ErrUnauthenticated) {
		t.Fatal(e)
	}
	execSQL(t, db, "UPDATE users SET deleted_at=NULL;ALTER TABLE users DROP COLUMN auth_version")
	if _, e = a.ReadMainQualification(ctx, b.Subject); !errors.Is(e, su.ErrAuthorityUnavailable) {
		t.Fatal(e)
	}
}
