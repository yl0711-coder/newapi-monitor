//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"testing"
)

func TestPGDirectoryGateRefusesOrphanAndKeepsProducerSeparate(t *testing.T) {
	f, _, w, old := realDirectoryWriter(t)
	ctx := context.Background()
	execSQL(t, f.db, `INSERT INTO site_usage.directory_runs(site_id,source_epoch,term,seq,binding_id,owner_term)
 VALUES('aliyun-hk',1,1,1,'dir',1)`)
	reviewOK(t, w.Release(ctx, old))
	next := acquireTestLease(t, w, "takeover")
	called := false
	fn := func(context.Context, *sql.Tx) error { called = true; return nil }
	if e := w.withDirectoryRunTx(ctx, old, DirectoryRun{1, 1}, fn); !errors.Is(e, ErrLeaseLost) || called {
		t.Fatal(e, called)
	}
	if e := w.withDirectoryRunTx(ctx, next, DirectoryRun{1, 1}, fn); !errors.Is(e, ErrDirectoryOwnership) || called {
		t.Fatal(e, called)
	}
	var owner int64
	var status string
	reviewOK(t, f.db.QueryRow("SELECT owner_term,status FROM site_usage.directory_runs WHERE seq=1").Scan(&owner, &status))
	if owner != 1 || status != "staging" {
		t.Fatal(owner, status)
	}
	execSQL(t, f.db, `INSERT INTO site_usage.directory_runs(site_id,source_epoch,term,seq,binding_id,owner_term)
 VALUES('aliyun-hk',1,1,2,'dir',$1)`, next.Term)
	// Producer term remains 1 while storage-writer term is now 2.
	reviewOK(t, w.withDirectoryRunTx(ctx, next, DirectoryRun{1, 2}, fn))
	if !called {
		t.Fatal("valid current run rejected")
	}
	called = false
	if e := w.withDirectoryRunTx(ctx, next, DirectoryRun{1, 99}, fn); !errors.Is(e, ErrDirectoryOwnership) || called {
		t.Fatal(e, called)
	}
	execSQL(t, f.db, "UPDATE site_usage.directory_runs SET status='rejected',finished_at=clock_timestamp() WHERE seq=2")
	if e := w.withDirectoryRunTx(ctx, next, DirectoryRun{1, 2}, fn); !errors.Is(e, ErrDirectoryOwnership) || called {
		t.Fatal(e, called)
	}
}
