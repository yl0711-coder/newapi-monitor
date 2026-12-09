package siteusage

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"path/filepath"
	"strings"
	"testing"

	_ "github.com/glebarez/go-sqlite"
)

const testMinute = 1796639640

func openTestDB(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	return db
}

func openTestStore(t *testing.T, path string) *SQLiteStore {
	t.Helper()
	s, err := OpenSQLite(t.Context(), openTestDB(t, path))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func archiveFor(t *testing.T, from, to string, envelopes ...Envelope) archive {
	t.Helper()
	b, err := Prepare(binding(), from, to, envelopes)
	if err != nil {
		t.Fatal(err)
	}
	a, err := makeArchive(b)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func event(o map[string]any) Envelope { return Envelope{"usage", fixture(o)} }

func mustImport(t *testing.T, s *SQLiteStore, a archive) ImportReceipt {
	t.Helper()
	r, err := s.ImportArchive(t.Context(), a.key, a.digest, a.body)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func mustUsage(t *testing.T, s *SQLiteStore, site string, start, end int64) UsageWindow {
	t.Helper()
	u, err := s.ReadUsageWindow(t.Context(), site, start, end)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func TestSQLiteImportPreservesUsageSemanticsAcrossReopenAndReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "site-usage.db")
	s := openTestStore(t, path)
	a := archiveFor(t, "a", "b", event(nil),
		event(map[string]any{"source_log_id": 43, "quota": 5, "prompt_tokens": 7, "completion_tokens": 3, "cache_read_tokens": 0}),
		event(map[string]any{"source_log_id": 44, "event_type": "refund", "quota": -12}),
		event(map[string]any{"source_log_id": 45, "created_at": testMinute + 120, "quota": 6, "cache_read_tokens": 4}),
		Envelope{"smoke", fixture(map[string]any{"record_kind": "smoke"})})
	if r := mustImport(t, s, a); r.Replay || r.Imported != 4 || r.Duplicate != 0 || r.SmokeExcluded != 1 {
		t.Fatalf("invalid import result: %+v", r)
	}
	if err := s.db.Close(); err != nil {
		t.Fatal(err)
	}
	s = openTestStore(t, path)
	if r := mustImport(t, s, a); !r.Replay || r.Imported != 4 {
		t.Fatalf("lost durable receipt: %+v", r)
	}
	b := archiveFor(t, "b", "c", event(map[string]any{"channel_name": "renamed"}),
		event(map[string]any{"source_log_id": 45, "created_at": testMinute + 120, "quota": 6, "cache_read_tokens": 4}))
	if r := mustImport(t, s, b); r.Imported != 0 || r.Duplicate != 2 {
		t.Fatalf("renamed/replayed event double-counted: %+v", r)
	}
	checkUsageSemantics(t, s)
}

func checkUsageSemantics(t *testing.T, s *SQLiteStore) {
	t.Helper()
	u := mustUsage(t, s, HongKongSite, testMinute, testMinute+180)
	if u.ConsumptionCount != 3 || u.RefundCount != 1 || u.ConsumeQuota != 12356 || u.RefundQuota != -12 ||
		u.PromptTokens != 2055 || u.CompletionTokens != 35 || u.CacheReadKnown != 2 || u.CacheReadTotal != 4 ||
		u.CacheWriteKnown != 3 || u.ObservedMinutes != 2 || u.PeakObservedUsageRPM != 2 || u.PeakObservedTPM != 1050 {
		t.Fatalf("incorrect observed counters: %+v", u)
	}
	if next := mustUsage(t, s, HongKongSite, testMinute+60, testMinute+120); next.ObservedMinutes != 0 {
		t.Fatal("missing minute synthesized or crossed exclusive end", next)
	}
	if main := mustUsage(t, s, MainSite, testMinute, testMinute+180); main.ObservedMinutes != 0 {
		t.Fatal("HK usage affected main site", main)
	}
}

func TestSQLiteRejectsConflictsAndPreservesAtomicity(t *testing.T) {
	s := openTestStore(t, ":memory:")
	mustImport(t, s, archiveFor(t, "a", "b", event(nil)))
	c := archiveFor(t, "b", "c", event(map[string]any{"source_log_id": 43}), event(map[string]any{"quota": 12346}))
	if _, err := s.ImportArchive(t.Context(), c.key, c.digest, c.body); !errors.Is(err, ErrConflict) {
		t.Fatal("conflicting record not blocked", err)
	}
	c = archiveFor(t, "a", "b", event(map[string]any{"source_log_id": 44}))
	if _, err := s.ImportArchive(t.Context(), c.key, c.digest, c.body); !errors.Is(err, ErrConflict) {
		t.Fatal("conflicting object-body replay not blocked", err)
	}
	assertStoreCounts(t, s, 1, 1)
	if u := mustUsage(t, s, HongKongSite, testMinute, testMinute+60); u.ConsumptionCount != 1 || u.ConsumeQuota != 12345 {
		t.Fatal("failed transaction changed minute totals", u)
	}
}

func assertStoreCounts(t *testing.T, s *SQLiteStore, events, imports int) {
	t.Helper()
	var gotEvents, gotImports int
	e := s.db.QueryRowContext(t.Context(), "SELECT (SELECT count(*) FROM site_usage_events), (SELECT count(*) FROM site_usage_imports)").Scan(&gotEvents, &gotImports)
	if e != nil || gotEvents != events || gotImports != imports {
		t.Fatalf("incorrect durable state: events=%d imports=%d error=%v", gotEvents, gotImports, e)
	}
}

func TestSQLiteArchiveBoundaryRejectsWrongKeysAndAlteredJSON(t *testing.T) {
	s := openTestStore(t, ":memory:")
	a := archiveFor(t, "a", "b", event(nil))
	altered := []byte(strings.Replace(string(a.body), `"quota":12345`, `"quota":12,"quota":12345`, 1))
	for _, tc := range []struct {
		key, digest string
		body        []byte
	}{
		{strings.Replace(a.key, HongKongSite, MainSite, 1), a.digest, a.body},
		{a.key, strings.Repeat("0", 64), a.body},
		{a.key, hashBytes(altered), altered},
		{a.key, hashBytes(append([]byte(" "), a.body...)), append([]byte(" "), a.body...)},
	} {
		if _, err := s.ImportArchive(t.Context(), tc.key, tc.digest, tc.body); !errors.Is(err, ErrBatch) {
			t.Fatal("altered archive accepted", err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.ImportArchive(ctx, a.key, a.digest, a.body); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled import not rejected", err)
	}
	assertStoreCounts(t, s, 0, 0)
}

func TestSQLiteFailedCounterUpdateRollsBackReceiptAndEvent(t *testing.T) {
	s := openTestStore(t, ":memory:")
	mustImport(t, s, archiveFor(t, "a", "b", event(map[string]any{"quota": int64(math.MaxInt64)})))
	a := archiveFor(t, "b", "c", event(map[string]any{"source_log_id": 43, "quota": 1}))
	if _, err := s.ImportArchive(t.Context(), a.key, a.digest, a.body); err == nil {
		t.Fatal("overflow unexpectedly stored as REAL")
	}
	assertStoreCounts(t, s, 1, 1)
	if u := mustUsage(t, s, HongKongSite, testMinute, testMinute+60); u.ConsumeQuota != math.MaxInt64 {
		t.Fatal("overflow damaged committed values", u)
	}
}

func TestSQLiteNeverInitializesAnExistingUnrelatedDatabase(t *testing.T) {
	db := openTestDB(t, ":memory:")
	if _, err := db.Exec("CREATE TABLE users(id INTEGER)"); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenSQLite(t.Context(), db); !errors.Is(err, ErrStore) {
		t.Fatal("modified an unrelated database", err)
	}
	var appID, tableCount int
	e := db.QueryRow("PRAGMA application_id").Scan(&appID)
	f := db.QueryRow("SELECT count(*) FROM sqlite_master WHERE type='table'").Scan(&tableCount)
	if e != nil || f != nil || appID != 0 || tableCount != 1 {
		t.Fatal("unrelated database changed", appID, tableCount, e, f)
	}
}

func TestSQLiteSmokeOnlyArchiveProducesNoMinute(t *testing.T) {
	s := openTestStore(t, ":memory:")
	a := archiveFor(t, "a", "b", Envelope{"smoke", fixture(map[string]any{"record_kind": "smoke"})})
	if r := mustImport(t, s, a); r.Imported != 0 || r.SmokeExcluded != 1 {
		t.Fatal("smoke persisted as usage", r)
	}
	assertStoreCounts(t, s, 0, 1)
	if u := mustUsage(t, s, HongKongSite, testMinute, testMinute+60); u.ObservedMinutes != 0 {
		t.Fatal("smoke misrepresented source coverage", u)
	}
}
