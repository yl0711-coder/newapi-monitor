//go:build siteusage_pgtest

package pgstore

import (
	"encoding/json"
	"errors"
	"fmt"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
	"math/big"
	"math/rand"
	"sort"
	"testing"
	"time"
)

func modelRecord(id int64) wirev1.Record {
	zero := int64(0)
	n := id * 3
	name := fmt.Sprint("channel-", id%3)
	r := wirev1.Record{SchemaVersion: 1, Kind: "usage", Site: "aliyun-hk", SourceLogID: id, CreatedAt: 1797728400 + id%3*3600 + id, EventType: "consume", UserID: id % 5, TokenID: id % 4, ChannelID: id % 3, ChannelName: &name, Group: fmt.Sprint("group-", id%2), Model: []string{"model", "Model"}[id%2], RequestID: fmt.Sprint("request-", id), Quota: id * 31, PromptTokens: id * 11, CompletionTokens: id * 7}
	if id%4 == 0 {
		r.EventType = "refund"
		r.Quota = -id * 9
	}
	if id%3 == 0 {
		r.CacheReadTokens = &zero
	} else if id%3 == 1 {
		r.CacheReadTokens = &n
	}
	if id%2 == 0 {
		r.CacheWriteTokens = &zero
	}
	return r
}
func assertModel(t *testing.T, f *accessFixtureState, expected map[int64]wirev1.Record, receipts int, revisions map[int64]int64) {
	t.Helper()
	facts, gotReceipts := rawCounts(t, f)
	if facts != len(expected) || gotReceipts != receipts {
		t.Fatal("model counts", facts, len(expected), gotReceipts, receipts)
	}
	rows, e := f.db.Query(`SELECT schema_version,record_kind,site_id,source_log_id,created_at,event_type,user_id,token_id,channel_id,channel_name,group_name,model,request_id,quota,prompt_tokens,completion_tokens,cache_read_tokens,cache_write_tokens FROM site_usage.events ORDER BY source_log_id`)
	reviewOK(t, e)
	for rows.Next() {
		var r wirev1.Record
		reviewOK(t, rows.Scan(&r.SchemaVersion, &r.Kind, &r.Site, &r.SourceLogID, &r.CreatedAt, &r.EventType, &r.UserID, &r.TokenID, &r.ChannelID, &r.ChannelName, &r.Group, &r.Model, &r.RequestID, &r.Quota, &r.PromptTokens, &r.CompletionTokens, &r.CacheReadTokens, &r.CacheWriteTokens))
		want, ok := expected[r.SourceLogID]
		a, e := json.Marshal(r)
		reviewOK(t, e)
		b, e := json.Marshal(want)
		reviewOK(t, e)
		if !ok || string(a) != string(b) {
			rows.Close()
			t.Fatalf("model row %d\n%s\n%s", r.SourceLogID, a, b)
		}
	}
	reviewOK(t, rows.Err())
	reviewOK(t, rows.Close())
	sum := new(big.Int)
	for _, r := range expected {
		sum.Add(sum, big.NewInt(r.Quota))
	}
	var actual string
	reviewOK(t, f.db.QueryRow("SELECT coalesce(sum(quota::numeric),0)::text FROM site_usage.events").Scan(&actual))
	if actual != sum.String() {
		t.Fatal("model quota", actual, sum)
	}
	rows, e = f.db.Query("SELECT hour_start,input_rev FROM site_usage.hour_state ORDER BY hour_start")
	reviewOK(t, e)
	count := 0
	for rows.Next() {
		var h, rev int64
		reviewOK(t, rows.Scan(&h, &rev))
		if revisions[h] != rev {
			rows.Close()
			t.Fatal("model input revision", h, rev, revisions[h])
		}
		count++
	}
	reviewOK(t, rows.Err())
	reviewOK(t, rows.Close())
	if count != len(revisions) {
		t.Fatal(count, len(revisions))
	}
}
func TestPGImportMixedFailureSequenceMatchesIndependentModel(t *testing.T) {
	for _, seed := range []int64{2347, 8349} {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			f, w, l, tr, _ := discoveryFixture(t)
			rng := rand.New(rand.NewSource(seed))
			expected := map[int64]wirev1.Record{}
			revisions := map[int64]int64{}
			receipts := 0
			for i := 0; i < 24; i++ {
				b := wirev1.Batch{SchemaVersion: 1, Binding: tr.Binding, FromCursor: fmt.Sprintf("model_%d_%d", seed, i), ToCursor: fmt.Sprintf("model_%d_%d_end", seed, i), Records: []wirev1.Record{}, SmokeExcluded: i % 2}
				for j := 0; j < 4; j++ {
					r := modelRecord(int64(rng.Intn(16) + 1))
					if _, ok := expected[r.SourceLogID]; ok {
						rename := fmt.Sprint("renamed-", i)
						r.ChannelName = &rename
					}
					b.Records = append(b.Records, r)
				}
				mode := i % 6
				if mode == 5 {
					ids := []int64{}
					for id := range expected {
						ids = append(ids, id)
					}
					sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
					changed := expected[ids[0]]
					changed.Quota++
					fresh := modelRecord(90000 + int64(i))
					fresh.CreatedAt = changed.CreatedAt
					fresh.UserID = 9000
					fresh.TokenID = 9000
					fresh.ChannelID = 9000
					b.Records = []wirev1.Record{fresh, changed}
				}
				c, ev := discoverImport(t, w, l, tr, testArchive(t, tr, b))
				if mode == 5 {
					_, e := w.Import(t.Context(), l, c, ev)
					if !errors.Is(e, ErrImportConflict) {
						t.Fatal(i, e)
					}
					var partial int
					reviewOK(t, f.db.QueryRow("SELECT (SELECT count(*) FROM site_usage.accounts WHERE user_id=9000)+(SELECT count(*) FROM site_usage.token_refs WHERE token_id=9000)+(SELECT count(*) FROM site_usage.channel_refs WHERE channel_id=9000)").Scan(&partial))
					if partial != 0 {
						t.Fatal("partial identities", partial)
					}
					assertModel(t, f, expected, receipts, revisions)
					continue
				}
				fresh := map[int64]wirev1.Record{}
				for _, r := range b.Records {
					if _, ok := expected[r.SourceLogID]; !ok {
						if _, ok := fresh[r.SourceLogID]; !ok {
							fresh[r.SourceLogID] = r
						}
					}
				}
				var out ImportResult
				var e error
				switch mode {
				case 1:
					reviewOK(t, w.RetryImport(t.Context(), l, c, time.Hour))
					_, e = w.Import(t.Context(), l, c, ev)
					if !errors.Is(e, ErrImportJob) {
						t.Fatal("retry accepted old attempt", e)
					}
					execSQL(t, f.db, "UPDATE site_usage.ingest_jobs SET next_retry=clock_timestamp()-interval '1 second' WHERE state='retry'")
					c, e = w.ClaimNextImport(t.Context(), l, tr, false, time.Hour)
					reviewOK(t, e)
					out, e = w.Import(t.Context(), l, c, ev)
					reviewOK(t, e)
				case 2:
					reviewOK(t, w.Release(t.Context(), l))
					old := l
					l = acquireTestLease(t, w, fmt.Sprint("incarnation-", i))
					_, e = w.Import(t.Context(), old, c, ev)
					if !errors.Is(e, ErrLeaseLost) {
						t.Fatal("old writer survived", e)
					}
					c, e = w.ClaimNextImport(t.Context(), l, tr, false, time.Hour)
					reviewOK(t, e)
					out, e = w.Import(t.Context(), l, c, ev)
					reviewOK(t, e)
				case 3:
					unknown := uncertainImportWriter(t, f)
					out, e = unknown.Import(t.Context(), l, c, ev)
					reviewOK(t, unknown.db.Close())
					if !errors.Is(e, ErrCommitUnknown) || out.Inserted != 0 || out.Receipt.BatchID != "" {
						t.Fatal(out, e)
					}
					out, e = w.ReconcileImport(t.Context(), l, ev.Archive)
					reviewOK(t, e)
					if !out.Replay || out.Receipt.New != int64(len(fresh)) {
						t.Fatal(out, len(fresh))
					}
				case 4:
					w.db.SetMaxOpenConns(2)
					type result struct {
						out ImportResult
						e   error
					}
					done := make(chan result, 2)
					start := make(chan struct{})
					for j := 0; j < 2; j++ {
						go func() { <-start; o, e := w.Import(t.Context(), l, c, ev); done <- result{o, e} }()
					}
					close(start)
					inserted := int64(0)
					for j := 0; j < 2; j++ {
						got := <-done
						reviewOK(t, got.e)
						inserted += got.out.Inserted
						out = got.out
					}
					if inserted != int64(len(fresh)) {
						t.Fatal(inserted, len(fresh))
					}
				default:
					out, e = w.Import(t.Context(), l, c, ev)
					reviewOK(t, e)
				}
				if out.Receipt.New != int64(len(fresh)) || out.Receipt.New+out.Receipt.Duplicate != 4 || out.Receipt.Smoke != int64(i%2) {
					t.Fatal(i, out, len(fresh))
				}
				touched := map[int64]bool{}
				for id, r := range fresh {
					expected[id] = r
					touched[r.CreatedAt/3600*3600] = true
				}
				for h := range touched {
					revisions[h]++
				}
				receipts++
				// Repeat the identical completion after every success, including lost ACK:
				// no input revision, audit time or immutable receipt should be recreated.
				replay, e := w.Import(t.Context(), l, c, ev)
				reviewOK(t, e)
				if !replay.Replay || replay.Inserted != 0 || replay.Receipt != out.Receipt {
					t.Fatal("model replay", replay, out)
				}
				assertModel(t, f, expected, receipts, revisions)
			}
			t.Logf("MODEL seed=%d rounds=24 final_events=%d receipts=%d", seed, len(expected), receipts)
		})
	}
}
