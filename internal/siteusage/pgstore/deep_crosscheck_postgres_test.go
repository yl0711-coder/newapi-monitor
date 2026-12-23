//go:build siteusage_pgtest

package pgstore

import (
	"errors"
	"fmt"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"testing"
	"time"
)

func TestPGDepthChurn(t *testing.T) {
	f, w, l, tr, p := discoveryFixture(t)
	page := su.ArchivePage{Complete: true}
	for i := 1; i <= 500; i++ {
		o := discovered("a")
		o.Key = tr.Prefix + fmt.Sprintf("batch=%064x.json", i)
		page.Objects = append(page.Objects, o)
	}
	for i := 0; i < 4; i++ {
		var lsn string
		reviewOK(t, f.db.QueryRow("select pg_current_wal_insert_lsn()::text").Scan(&lsn))
		start := time.Now()
		r, e := w.Discover(t.Context(), l, tr, p, page)
		reviewOK(t, e)
		p = r.Position
		elapsed := time.Since(start)
		var size int64
		var cnt, bad, pages int
		reviewOK(t, f.db.QueryRow("select (pg_current_wal_insert_lsn()-$1::pg_lsn)::bigint,count(*),count(*) filter(where observation_rev<>1),(select count(*) from site_usage.scan_pages) from site_usage.ingest_jobs", lsn).Scan(&size, &cnt, &bad, &pages))
		t.Log("scan", i+1, "WAL bytes", size, "elapsed", elapsed, "rows", cnt, "changed", bad, "page receipts", pages)
		if cnt != 500 || bad != 0 || pages != i+1 {
			t.Fatal(cnt, bad, pages)
		}
	}
}
func TestPGDepthTerminalRaces(t *testing.T) {
	for _, op := range []string{"retry", "reject", "reclaim", "same", "release", "changed"} {
		t.Run(op, func(t *testing.T) {
			f, w, l, tr, _ := discoveryFixture(t)
			w.db.SetMaxOpenConns(2)
			ctx := t.Context()
			for i := 0; i < 5; i++ {
				b := importBatches(t)[0]
				b.Records = b.Records[:1]
				b.Records[0].SourceLogID = int64(i + 1)
				b.FromCursor = fmt.Sprint("race", i)
				c, ev := discoverImport(t, w, l, tr, testArchive(t, tr, b))
				start := make(chan struct{})
				done := make(chan error, 2)
				go func() { <-start; _, e := w.Import(ctx, l, c, ev); done <- e }()
				go func() {
					<-start
					var e error
					switch op {
					case "retry":
						e = w.RetryImport(ctx, l, c, time.Hour)
					case "reject":
						e = w.RejectImport(ctx, l, c)
					case "reclaim":
						_, e = w.ClaimNextImport(ctx, l, tr, false, time.Hour)
					case "same":
						_, e = w.Import(ctx, l, c, ev)
					case "release":
						e = w.Release(ctx, l)
					case "changed":
						p, x := w.ScanPosition(ctx, l, tr)
						if x != nil {
							done <- x
							return
						}
						_, e = w.Discover(ctx, l, tr, p, su.ArchivePage{Complete: true, Objects: []su.ArchiveCandidate{{Key: c.Key, Size: c.Size, ETag: "changed", ModifiedAt: c.ModifiedAt}}})
					}
					done <- e
				}()
				close(start)
				for j := 0; j < 2; j++ {
					e := <-done
					if e != nil && !errors.Is(e, ErrNoImportWork) && !errors.Is(e, ErrImportJob) && !errors.Is(e, ErrLeaseLost) {
						t.Fatal(e)
					}
				}
				if op == "release" {
					l = acquireTestLease(t, w, fmt.Sprint("after", i))
				}
				var facts, receipts, bad int
				var s string
				reviewOK(t, f.db.QueryRow("SELECT (select count(*) from site_usage.events where first_batch_id=$1),(select count(*) from site_usage.imports where batch_id=$1),(select count(*) from site_usage.ingest_rejections where object_key=$2),state from site_usage.ingest_jobs where object_key=$2", ev.Archive.BatchID(), c.Key).Scan(&facts, &receipts, &bad, &s))
				if facts != receipts || receipts+bad > 1 || s == "imported" && facts != 1 || s == "quarantined" && bad != 1 || op == "same" && facts != 1 || op == "changed" && s != "pending" {
					t.Fatal(i, s, facts, receipts, bad)
				}
				if s == "in_flight" || s == "pending" {
					var obs int64
					reviewOK(t, f.db.QueryRow("select observation_rev from site_usage.ingest_jobs where object_key=$1", c.Key).Scan(&obs))
					q, e := w.ClaimImport(ctx, l, tr, c.Key, obs, false)
					reviewOK(t, e)
					ev.ETag = q.ETag
					_, e = w.Import(ctx, l, q, ev)
					reviewOK(t, e)
				}
			}
			n, r := rawCounts(t, f)
			t.Log("5 pairs", n, r)
			if n != r {
				t.Fatal(n, r)
			}
		})
	}
}
