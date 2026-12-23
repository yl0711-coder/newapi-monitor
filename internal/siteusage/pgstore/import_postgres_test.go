//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
	"testing"
	"time"
)

func importBatches(t *testing.T) []wirev1.Batch {
	t.Helper()
	var g []struct{ Body wirev1.Batch }
	reviewOK(t, json.Unmarshal(importVector, &g))
	out := []wirev1.Batch{}
	for _, v := range g {
		out = append(out, v.Body)
	}
	return out
}
func testArchive(t *testing.T, tr wirev1.Trust, b wirev1.Batch) wirev1.Verified {
	t.Helper()
	body, e := json.Marshal(b)
	reviewOK(t, e)
	identity, _ := json.Marshal(struct {
		Binding  wirev1.Binding
		From, To string
	}{b.Binding, b.FromCursor, b.ToCursor})
	id := sha256.Sum256(identity)
	sum := sha256.Sum256(body)
	key := wirev1.NamespacePrefix + "batch=" + hex.EncodeToString(id[:]) + ".json"
	v, e := wirev1.Verify(t.Context(), tr, tr.Bucket, key, hex.EncodeToString(sum[:]), body)
	reviewOK(t, e)
	return v
}
func discoverImport(t *testing.T, w *Writer, l Lease, tr wirev1.Trust, v wirev1.Verified) (ImportClaim, ImportEvidence) {
	t.Helper()
	ctx := t.Context()
	p, e := w.ScanPosition(ctx, l, tr)
	reviewOK(t, e)
	at := time.Unix(1797732000, 0)
	_, e = w.Discover(ctx, l, tr, p, su.ArchivePage{Complete: true, Objects: []su.ArchiveCandidate{{Key: v.ObjectKey(), Size: v.Size(), ETag: v.Digest(), ModifiedAt: at}}})
	reviewOK(t, e)
	var obs int64
	reviewOK(t, w.db.QueryRow("SELECT observation_rev FROM site_usage.ingest_jobs WHERE object_key=$1", v.ObjectKey()).Scan(&obs))
	claim, e := w.ClaimImport(ctx, l, tr, v.ObjectKey(), obs, false)
	reviewOK(t, e)
	return claim, ImportEvidence{Archive: v, ETag: v.Digest(), ModifiedAt: at, ObjectVersion: "v-test"}
}
func rawCounts(t *testing.T, f *accessFixtureState) (int, int) {
	t.Helper()
	var facts, receipts int
	reviewOK(t, f.db.QueryRow("SELECT (SELECT count(*) FROM site_usage.events),(SELECT count(*) FROM site_usage.imports)").Scan(&facts, &receipts))
	return facts, receipts
}
func TestPGImportVectorLateReplayAndDuplicateBatch(t *testing.T) {
	f, w, l, tr, _ := discoveryFixture(t)
	ctx := context.Background()
	b := importBatches(t)
	v := testArchive(t, tr, b[0])
	c, ev := discoverImport(t, w, l, tr, v)
	r, e := w.Import(ctx, l, c, ev)
	reviewOK(t, e)
	if r.Replay || r.Receipt.New != 5 || r.Inserted != 5 || r.Receipt.Smoke != 1 || len(r.DirtyHours) != 2 {
		t.Fatal(r)
	}
	again, e := w.Import(ctx, l, c, ev)
	reviewOK(t, e)
	if !again.Replay || again.Inserted != 0 || again.Receipt != r.Receipt || len(again.DirtyHours) != 0 {
		t.Fatal(again)
	}
	late := testArchive(t, tr, b[1])
	lc, le := discoverImport(t, w, l, tr, late)
	_, e = w.Import(ctx, l, lc, le)
	reviewOK(t, e)
	var count, refund int
	var quota, refundQuota string
	reviewOK(t, f.db.QueryRow("SELECT count(*) FILTER(WHERE event_type='consume'),coalesce(sum(quota::numeric) FILTER(WHERE event_type='consume'),0)::text,count(*) FILTER(WHERE event_type='refund'),coalesce(sum(quota::numeric) FILTER(WHERE event_type='refund'),0)::text FROM site_usage.events WHERE created_at>=1797728400 AND created_at<1797732000").Scan(&count, &quota, &refund, &refundQuota))
	if count != 4 || quota != "3704" || refund != 1 || refundQuota != "250" {
		t.Fatal(count, quota, refund, refundQuota)
	}
	var known, missing, writeKnown, writeMissing int
	reviewOK(t, f.db.QueryRow("SELECT count(cache_read_tokens),count(*)-count(cache_read_tokens),count(cache_write_tokens),count(*)-count(cache_write_tokens) FROM site_usage.events WHERE event_type='consume' AND source_log_id<>99 AND created_at<1797732000").Scan(&known, &missing, &writeKnown, &writeMissing))
	if known != 2 || missing != 1 || writeKnown != 2 || writeMissing != 1 {
		t.Fatal(known, missing, writeKnown, writeMissing)
	}
	var rev int
	reviewOK(t, f.db.QueryRow("SELECT input_rev FROM site_usage.hour_state WHERE hour_start=1797728400").Scan(&rev))
	if rev != 2 {
		t.Fatal(rev)
	}
	b[0].FromCursor = "dup"
	b[0].ToCursor = "dup_end"
	name := "renamed"
	b[0].Records[1].ChannelName = &name
	dc, de := discoverImport(t, w, l, tr, testArchive(t, tr, b[0]))
	dup, e := w.Import(ctx, l, dc, de)
	reviewOK(t, e)
	if dup.Receipt.New != 0 || dup.Receipt.Duplicate != 5 || len(dup.DirtyHours) != 0 {
		t.Fatal(dup)
	}
	var label string
	reviewOK(t, f.db.QueryRow("SELECT channel_name FROM site_usage.events WHERE source_log_id=100").Scan(&label))
	if label != "演示甲" {
		t.Fatal("label overwritten", label)
	}
	reviewOK(t, f.db.QueryRow("SELECT input_rev FROM site_usage.hour_state WHERE hour_start=1797728400").Scan(&rev))
	if rev != 2 {
		t.Fatal("duplicate dirtied", rev)
	}
	facts, receipts := rawCounts(t, f)
	if facts != 6 || receipts != 3 {
		t.Fatal(facts, receipts)
	}
	var hours int
	reviewOK(t, f.db.QueryRow("SELECT count(*) FROM site_usage.batch_hours").Scan(&hours))
	if hours != 5 {
		t.Fatal("duplicate hours lost", hours)
	}
	comparison := map[string]any{
		"rows":     canonicalImportRows(t, f.db, "SELECT site_id,source_log_id,encode(fingerprint,'hex'),created_at,event_type,user_id,token_id,channel_id,channel_name,group_name,model,request_id,quota,prompt_tokens,completion_tokens,cache_read_tokens,cache_write_tokens FROM site_usage.events ORDER BY source_log_id", 17),
		"receipts": canonicalImportRows(t, f.db, "SELECT batch_id,encode(body_sha,'hex'),new_count,dup_count,smoke_count FROM site_usage.imports ORDER BY batch_id", 5),
	}
	raw, e := json.Marshal(comparison)
	reviewOK(t, e)
	t.Log("IMPORT_VECTOR_COMPARE=" + string(raw))
}

func canonicalImportRows(t *testing.T, db *sql.DB, query string, n int) [][]*string {
	t.Helper()
	out := [][]*string{}
	rows, e := db.Query(query)
	reviewOK(t, e)
	defer rows.Close()
	for rows.Next() {
		fields := make([]sql.NullString, n)
		args := make([]any, n)
		for i := range args {
			args[i] = &fields[i]
		}
		reviewOK(t, rows.Scan(args...))
		line := make([]*string, n)
		for i, v := range fields {
			if v.Valid {
				s := v.String
				line[i] = &s
			}
		}
		out = append(out, line)
	}
	reviewOK(t, rows.Err())
	return out
}
func TestPGImportConflictRollsBackAndRevokes(t *testing.T) {
	for _, mode := range []string{"event", "batch", "within_batch"} {
		t.Run(mode, func(t *testing.T) {
			f, w, l, tr, _ := discoveryFixture(t)
			b := importBatches(t)[0]
			c, ev := discoverImport(t, w, l, tr, testArchive(t, tr, b))
			_, e := w.Import(t.Context(), l, c, ev)
			reviewOK(t, e)
			reviewOK(t, w.EnsureViewState(t.Context(), l))
			before, e := viewRevisionRow(t.Context(), f.db, hkScope, false)
			reviewOK(t, e)
			if mode != "batch" {
				b.FromCursor = "conflict"
				b.ToCursor = "end_conflict"
			}
			b.Records = b.Records[1:2]
			b.Records[0].Quota++
			fresh := b.Records[0]
			fresh.SourceLogID = 106
			fresh.UserID = 900
			fresh.ChannelID = 901
			b.Records = append([]wirev1.Record{fresh}, b.Records...)
			if mode == "within_batch" {
				b.Records[1] = fresh
				b.Records[1].Quota++
			}
			cc, ce := discoverImport(t, w, l, tr, testArchive(t, tr, b))
			got, e := w.Import(t.Context(), l, cc, ce)
			if !errors.Is(e, ErrImportConflict) || got.Receipt.BatchID != "" {
				t.Fatal(got, e)
			}
			facts, receipts := rawCounts(t, f)
			if facts != 5 || receipts != 1 {
				t.Fatal("partial facts", facts, receipts)
			}
			var leaked int
			reviewOK(t, f.db.QueryRow("SELECT count(*) FROM site_usage.accounts WHERE user_id=900").Scan(&leaked))
			if leaked != 0 {
				t.Fatal("partial placeholder")
			}
			after, e := viewRevisionRow(t.Context(), f.db, hkScope, false)
			reviewOK(t, e)
			if after != before {
				t.Fatal(after)
			}
			var blocked, quarantine int
			reviewOK(t, f.db.QueryRow("SELECT (SELECT count(*) FROM site_usage.hour_state WHERE blocked_reason='ingest_conflict'),(SELECT count(*) FROM site_usage.ingest_conflicts)").Scan(&blocked, &quarantine))
			if blocked < 1 || quarantine != 1 {
				t.Fatal(blocked, quarantine)
			}
			var revoked int
			reviewOK(t, f.db.QueryRow("SELECT count(*) FROM site_usage.hour_state WHERE blocked_reason='ingest_conflict' AND revoke_rev>1 AND proof_rev IS NULL").Scan(&revoked))
			if revoked < 1 {
				t.Fatal("affected hour not revoked")
			}
			if _, e = w.Import(t.Context(), l, cc, ce); !errors.Is(e, ErrImportJob) {
				t.Fatal("quarantine replay", e)
			}
		})
	}
}
func TestPGImportSQLFailureLeavesClaimAndNoPartialFacts(t *testing.T) {
	f, w, l, tr, _ := discoveryFixture(t)
	b := importBatches(t)[0]
	c, ev := discoverImport(t, w, l, tr, testArchive(t, tr, b))
	execSQL(t, f.db, "ALTER TABLE site_usage.events ADD CONSTRAINT reject_synthetic_event CHECK(source_log_id<>101) NOT VALID")
	r, e := w.Import(t.Context(), l, c, ev)
	if e == nil || r.Inserted != 0 {
		t.Fatal(r, e)
	}
	facts, receipts := rawCounts(t, f)
	if facts != 0 || receipts != 0 {
		t.Fatal(facts, receipts)
	}
	var state string
	reviewOK(t, f.db.QueryRow("SELECT state FROM site_usage.ingest_jobs").Scan(&state))
	if state != "in_flight" {
		t.Fatal(state)
	}
	execSQL(t, f.db, "ALTER TABLE site_usage.events DROP CONSTRAINT reject_synthetic_event")
	_, e = w.Import(t.Context(), l, c, ev)
	reviewOK(t, e)
}
