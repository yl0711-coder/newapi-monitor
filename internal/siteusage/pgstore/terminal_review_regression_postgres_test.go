//go:build siteusage_pgtest

package pgstore

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestPGAstraFinality(t *testing.T) {
	for _, mode := range []string{"invalid", "batch", "event", "batch-lost-ack", "stale"} {
		t.Run(mode, func(t *testing.T) {
			f, w, l, tr, _ := discoveryFixture(t)
			b := importBatches(t)[0]
			b.Records = b.Records[:1]
			ctx := t.Context()
			c, ev := discoverImport(t, w, l, tr, testArchive(t, tr, b))
			if mode == "invalid" {
				reviewOK(t, w.RejectImport(ctx, l, c))
			} else {
				_, e := w.Import(ctx, l, c, ev)
				reviewOK(t, e)
				if mode == "event" {
					b.FromCursor = "different"
				}
				b.Records[0].Quota++
				c, ev = discoverImport(t, w, l, tr, testArchive(t, tr, b))
				if mode == "batch-lost-ack" {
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
				if mode == "stale" {
					b.Records[0].Quota--
					_, _ = discoverImport(t, w, l, tr, testArchive(t, tr, b))
				}
			}
			read := func() string {
				var s string
				reviewOK(t, f.db.QueryRow(`SELECT concat('reason=',coalesce(error_kind,'-'),',K=',coalesce((select blocked_reason from site_usage.view_state),'none'),',blocked_hours=',(select count(*) from site_usage.hour_state where blocked_reason is not null),',rejects=',(select count(*) from site_usage.ingest_rejections),',dispositions=',(select count(*) from site_usage.conflict_dispositions),',facts=',(select count(*) from site_usage.events),',receipts=',(select count(*) from site_usage.imports)) FROM site_usage.ingest_jobs WHERE object_key=$1`, c.Key).Scan(&s))
				return s
			}
			before := intakeStateSnapshot(t, f)
			t.Log("before", read())
			e := w.RejectImport(ctx, l, c)
			t.Log("after", read(), "error", e)
			if mode == "invalid" {
				reviewOK(t, e)
			} else if !errors.Is(e, ErrImportJob) {
				t.Error("accepted different terminal outcome")
			}
			if intakeStateSnapshot(t, f) != before {
				t.Error("terminal state mutated")
			}
		})
	}
}
func TestPGAstraRevocations(t *testing.T) {
	f, w, l, tr, _ := discoveryFixture(t)
	ctx := t.Context()
	b := importBatches(t)[0]
	b.Records = b.Records[:1]
	orig := b.Records[0].CreatedAt
	for i := 0; i < 7; i++ {
		b.Records[0].CreatedAt = orig + int64(i%2)*7200
		c, ev := discoverImport(t, w, l, tr, testArchive(t, tr, b))
		_, e := w.Import(ctx, l, c, ev)
		if i%2 == 0 {
			reviewOK(t, e)
			continue
		}
		if !errors.Is(e, ErrImportConflict) {
			t.Fatal(e)
		}
		var n, disp, contents int
		reviewOK(t, f.db.QueryRow(`select count(*) filter(where blocked_reason='ingest_conflict' and proof_rev is null),(select count(*) from site_usage.conflict_dispositions),(select count(*) from site_usage.ingest_conflicts) from site_usage.hour_state`).Scan(&n, &disp, &contents))
		if n != 2 || disp != (i+1)/2 || contents != 1 {
			t.Fatal(n, disp, contents)
		}
		execSQL(t, f.db, "UPDATE site_usage.hour_state SET blocked_reason=NULL,proof_rev=55")
	}
	n, r := rawCounts(t, f)
	if n != 1 || r != 1 {
		t.Fatal(n, r)
	}
}
func TestPGAstraShardSeries(t *testing.T) {
	f, w, l, tr, _ := discoveryFixture(t)
	ids := []int64{0, 10, 11, 110, 9223372036854775807}
	tr, e := tr.WithShards(ids...)
	reviewOK(t, e)
	b := importBatches(t)[0]
	for _, id := range ids {
		t.Run(fmt.Sprint(id), func(t *testing.T) {
			if id != 0 {
				execSQL(t, f.db, "INSERT INTO site_usage.binding_shards VALUES('aliyun-hk',1,'hk_usage',$1)", id)
			}
			b.Binding.ShardID = id
			c, ev := discoverImport(t, w, l, tr, testArchive(t, tr, b))
			x, e := w.Import(t.Context(), l, c, ev)
			reviewOK(t, e)
			y, e := w.ReconcileImport(t.Context(), l, ev.Archive)
			reviewOK(t, e)
			if y.Receipt != x.Receipt || y.Inserted != 0 || !y.Replay || id != 0 && x.Inserted != 0 {
				t.Fatal(x, y)
			}
		})
	}
	n, r := rawCounts(t, f)
	if n != 5 || r != 5 {
		t.Fatal(n, r)
	}
	execSQL(t, f.db, "UPDATE site_usage.ingest_jobs SET verified_at=clock_timestamp()-interval '1 day'")
	for range ids {
		c, e := w.ClaimNextImport(t.Context(), l, tr, true, time.Hour)
		reviewOK(t, e)
		reviewOK(t, w.RetryImport(t.Context(), l, c, time.Hour))
	}
}
