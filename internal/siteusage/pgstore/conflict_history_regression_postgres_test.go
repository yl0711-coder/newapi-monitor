//go:build siteusage_pgtest

package pgstore

import (
	"errors"
	"testing"
)

func TestPGConflictHistoryReplacementCommitUnknownAndReappearance(t *testing.T) {
	f, w, l, tr, _ := discoveryFixture(t)
	ctx := t.Context()
	b := importBatches(t)[0]
	b.Records = b.Records[:1]
	b.Records[0].Quota = 30
	c, ev := discoverImport(t, w, l, tr, testArchive(t, tr, b))
	_, e := w.Import(ctx, l, c, ev)
	reviewOK(t, e)
	b.FromCursor = "unreceipted-conflict"
	b.Records[0].Quota = 31
	c, ev = discoverImport(t, w, l, tr, testArchive(t, tr, b))
	_, e = w.Import(ctx, l, c, ev)
	if !errors.Is(e, ErrImportConflict) {
		t.Fatal(e)
	}
	oldHour := b.Records[0].CreatedAt / 3600 * 3600
	b.Records[0].SourceLogID = 77
	b.Records[0].UserID = 77
	b.Records[0].Quota = 1234
	b.Records[0].CreatedAt += 86400
	for pass := 0; pass < 2; pass++ {
		if pass == 1 {
			// Model a separately handled risk clearance, NOT a product unblock API.
			execSQL(t, f.db, "UPDATE site_usage.view_state SET blocked_reason=NULL,control_rev=control_rev+1,revoke_rev=revoke_rev+1")
			execSQL(t, f.db, "UPDATE site_usage.hour_state SET blocked_reason=NULL,proof_rev=55")
			b.Records[0].Quota++
		}
		c, ev = discoverImport(t, w, l, tr, testArchive(t, tr, b))
		if pass == 0 {
			u := uncertainImportWriter(t, f)
			_, e = u.Import(ctx, l, c, ev)
			reviewOK(t, u.db.Close())
			if !errors.Is(e, ErrCommitUnknown) {
				t.Fatal(e)
			}
		} else {
			_, e = w.Import(ctx, l, c, ev)
			if !errors.Is(e, ErrImportConflict) {
				t.Fatal(e)
			}
		}
		reviewOK(t, w.Release(ctx, l))
		l = acquireTestLease(t, w, "recovery-holder")
		n, receipts := rawCounts(t, f)
		var quota string
		var placeholders int
		var blocked bool
		reviewOK(t, f.db.QueryRow("SELECT coalesce(sum(quota::numeric),0)::text FROM site_usage.events").Scan(&quota))
		reviewOK(t, f.db.QueryRow("SELECT count(*) FROM site_usage.accounts WHERE user_id=77").Scan(&placeholders))
		reviewOK(t, f.db.QueryRow("SELECT blocked_reason='ingest_conflict' FROM site_usage.view_state").Scan(&blocked))
		if n != 1 || receipts != 1 || quota != "30" || placeholders != 0 || !blocked {
			t.Fatal(n, receipts, quota, placeholders, blocked)
		}
		_, e = w.ReconcileImport(ctx, l, ev.Archive)
		if !errors.Is(e, ErrImportReceiptMissing) {
			t.Fatal("conflicted replacement has receipt", e)
		}
		// A stale reject cannot turn the scoped content disposition into bad-file evidence.
		before := intakeStateSnapshot(t, f)
		e = w.RejectImport(ctx, l, c)
		if !errors.Is(e, ErrImportJob) && !errors.Is(e, ErrLeaseLost) || intakeStateSnapshot(t, f) != before {
			t.Fatal("stale terminal mutation", e)
		}
	}
	var old int
	reviewOK(t, f.db.QueryRow("SELECT count(*) FROM site_usage.hour_state WHERE hour_start=$1", oldHour).Scan(&old))
	if old != 1 {
		t.Fatal("old impacted hour disappeared")
	}
}
