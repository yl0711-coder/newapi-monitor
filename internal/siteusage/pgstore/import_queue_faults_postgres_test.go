//go:build siteusage_pgtest

package pgstore

import (
	"database/sql"
	"errors"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

func uncertainImportWriter(t *testing.T, f *accessFixtureState) *Writer {
	t.Helper()
	// f's fixture has already enforced the exact local-only synthetic DSN.
	u, e := url.Parse(os.Getenv("SITE_USAGE_TEST_DSN"))
	reviewOK(t, e)
	u.User = url.UserPassword(f.spec.Writer+"_login", "p02-local-service")
	cfg, e := pgx.ParseConfig(u.String())
	reviewOK(t, e)
	var lose atomic.Bool
	lose.Store(true)
	db := sql.OpenDB(lostAckConnector{stdlib.GetConnector(*cfg), &lose})
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	w, e := NewWriter(db, hkScope, testWriterBudget())
	reviewOK(t, e)
	return w
}
func TestPGImportRejectionLostAcknowledgementDoesNotRevokeTwice(t *testing.T) {
	f, w, l, tr, _ := discoveryFixture(t)
	c, _ := discoverImport(t, w, l, tr, testArchive(t, tr, importBatches(t)[0]))
	unknown := uncertainImportWriter(t, f)
	if e := unknown.RejectImport(t.Context(), l, c); !errors.Is(e, ErrCommitUnknown) {
		t.Fatal(e)
	}
	var n int
	var state string
	reviewOK(t, f.db.QueryRow("SELECT (SELECT count(*) FROM site_usage.ingest_rejections),(SELECT state FROM site_usage.ingest_jobs)").Scan(&n, &state))
	if n != 1 || state != "quarantined" {
		t.Fatal("not a real committed failure", n, state)
	}
	before, e := viewRevisionRow(t.Context(), f.db, hkScope, false)
	reviewOK(t, e)
	reviewOK(t, w.RejectImport(t.Context(), l, c))
	after, e := viewRevisionRow(t.Context(), f.db, hkScope, false)
	reviewOK(t, e)
	if before != after || after.BlockedReason != "invalid_archive" {
		t.Fatal(before, after)
	}
	facts, receipts := rawCounts(t, f)
	if facts != 0 || receipts != 0 {
		t.Fatal(facts, receipts)
	}
}
func TestPGImportQueueLostClaimAcknowledgementReclaimsWithNewRevision(t *testing.T) {
	f, w, l, tr, _ := discoveryFixture(t)
	old, ev := discoverImport(t, w, l, tr, testArchive(t, tr, importBatches(t)[0]))
	unknown := uncertainImportWriter(t, f)
	c, e := unknown.ClaimNextImport(t.Context(), l, tr, false, time.Hour)
	if !errors.Is(e, ErrCommitUnknown) || c.Revision != 0 {
		t.Fatal(c, e)
	}
	var revision int64
	reviewOK(t, f.db.QueryRow("SELECT claim_rev FROM site_usage.ingest_jobs").Scan(&revision))
	if revision != old.Revision+1 {
		t.Fatal("not committed", revision, old)
	}
	if _, e = w.Import(t.Context(), l, old, ev); !errors.Is(e, ErrImportJob) {
		t.Fatal("old claim survived", e)
	}
	current, e := w.ClaimNextImport(t.Context(), l, tr, false, time.Hour)
	reviewOK(t, e)
	if current.Revision != revision+1 {
		t.Fatal(current, revision)
	}
	r, e := w.Import(t.Context(), l, current, ev)
	reviewOK(t, e)
	if r.Inserted != 5 {
		t.Fatal(r)
	}
	var attempt int
	reviewOK(t, f.db.QueryRow("SELECT attempt FROM site_usage.ingest_jobs").Scan(&attempt))
	if attempt != 0 {
		t.Fatal("successful verification did not reset retry streak", attempt)
	}
}
