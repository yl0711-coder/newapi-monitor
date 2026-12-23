//go:build siteusage_pgtest

package pgstore

import (
	"fmt"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
	"testing"
)

func TestPGImportConcurrentSameAndOverlappingBatches(t *testing.T) {
	for _, separate := range []bool{false, true} {
		t.Run(fmt.Sprint(separate), func(t *testing.T) {
			f, w, l, tr, _ := discoveryFixture(t)
			b := importBatches(t)[0]
			c1, e1 := discoverImport(t, w, l, tr, testArchive(t, tr, b))
			c2, e2 := c1, e1
			if separate {
				b.FromCursor = "overlap"
				b.ToCursor = "overlap_end"
				c2, e2 = discoverImport(t, w, l, tr, testArchive(t, tr, b))
			}
			w.db.SetMaxOpenConns(2)
			w.db.SetMaxIdleConns(2)
			type result struct {
				r ImportResult
				e error
			}
			ch := make(chan result, 2)
			start := make(chan struct{})
			for i := 0; i < 2; i++ {
				go func(i int) {
					<-start
					c, ev := c1, e1
					if i == 1 {
						c, ev = c2, e2
					}
					r, e := w.Import(t.Context(), l, c, ev)
					ch <- result{r, e}
				}(i)
			}
			close(start)
			var inserted int64
			replay := 0
			for i := 0; i < 2; i++ {
				v := <-ch
				reviewOK(t, v.e)
				inserted += v.r.Inserted
				if v.r.Replay {
					replay++
				}
			}
			if inserted != 5 || !separate && replay != 1 || separate && replay != 0 {
				t.Fatal(inserted, replay)
			}
			facts, receipts := rawCounts(t, f)
			want := 1
			if separate {
				want = 2
			}
			if facts != 5 || receipts != want {
				t.Fatal(facts, receipts)
			}
			var rev int
			reviewOK(t, f.db.QueryRow("SELECT input_rev FROM site_usage.hour_state WHERE hour_start=1797728400").Scan(&rev))
			if rev != 1 {
				t.Fatal("duplicate dirtied", rev)
			}
		})
	}
}
func TestPGImportMaximumBatchUsesBulkWrite(t *testing.T) {
	f, w, l, tr, _ := discoveryFixture(t)
	b := importBatches(t)[0]
	r := b.Records[0]
	b.Records = []wirev1.Record{}
	b.SmokeExcluded = 0
	for i := int64(1); i <= 500; i++ {
		next := r
		next.SourceLogID = 1000 + i
		b.Records = append(b.Records, next)
	}
	c, ev := discoverImport(t, w, l, tr, testArchive(t, tr, b))
	got, e := w.Import(t.Context(), l, c, ev)
	reviewOK(t, e)
	if got.Inserted != 500 || got.Receipt.Duplicate != 0 || len(got.DirtyHours) != 1 {
		t.Fatal(got)
	}
	facts, receipts := rawCounts(t, f)
	if facts != 500 || receipts != 1 {
		t.Fatal(facts, receipts)
	}
	var count int
	reviewOK(t, f.db.QueryRow("SELECT input_count FROM site_usage.batch_hours").Scan(&count))
	if count != 500 {
		t.Fatal(count)
	}
}
