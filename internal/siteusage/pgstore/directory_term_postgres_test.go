//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"database/sql"
	"testing"
)

func TestPGDirectoryOldTermCannotRestoreAName(t *testing.T) {
	f, db, w, lease := realDirectoryWriter(t)
	a := "A"
	if err := w.withWriterTx(context.Background(), lease, func(ctx context.Context, tx *sql.Tx) error {
		return writeProfileVersion(ctx, tx, 1, &a, true, true)
	}); err != nil {
		t.Fatal(err)
	}
	execSQL(t, f.db, `UPDATE site_usage.directory_producers SET state='frozen';
 INSERT INTO site_usage.directory_producers(site_id,source_epoch,term,binding_id,state,approval_ref) VALUES('aliyun-hk',1,2,'dir','active','synthetic')`)
	err := w.withWriterTx(context.Background(), lease, func(ctx context.Context, tx *sql.Tx) error {
		_, e := tx.ExecContext(ctx, `INSERT INTO site_usage.directory_runs(site_id,source_epoch,term,seq,binding_id,manifest_seen,observed_at,digest,row_count,chunks,owner_term)
 VALUES('aliyun-hk',1,2,1,'dir',true,1797732003,decode(repeat('00',32),'hex'),0,0,1);
 INSERT INTO site_usage.profile_versions VALUES('aliyun-hk',1,7,2,1,NULL,'missing');
 UPDATE site_usage.directory_runs SET status='accepted',finished_at=clock_timestamp() WHERE term=2;
 UPDATE site_usage.directory_head SET term=2,seq=1`)
		return e
	})
	if err != nil {
		t.Fatal(err)
	}
	err = w.withWriterTx(context.Background(), lease, func(ctx context.Context, tx *sql.Tx) error { return writeProfileVersion(ctx, tx, 999, &a, true, false) })
	wantedPGState(t, err, "23514")
	name, state := profileAt(t, db, hkScope, 7, 2, 1)
	if name.Valid || state != "missing" {
		t.Fatal("old term revived a name", name, state)
	}
}
