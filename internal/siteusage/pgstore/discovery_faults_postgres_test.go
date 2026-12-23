//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
)

func TestPGDiscoveryLostCommitAcknowledgementReplaysReceipt(t *testing.T) {
	f, w, l, tr, p := discoveryFixture(t)
	u, e := url.Parse(os.Getenv("SITE_USAGE_TEST_DSN"))
	reviewOK(t, e)
	u.User = url.UserPassword(f.spec.Writer+"_login", "p02-local-service")
	cfg, e := pgx.ParseConfig(u.String())
	reviewOK(t, e)
	var lose atomic.Bool
	lose.Store(true)
	db := sql.OpenDB(lostAckConnector{stdlib.GetConnector(*cfg), &lose})
	db.SetMaxOpenConns(1)
	defer db.Close()
	uncertain, e := NewWriter(db, hkScope, testWriterBudget())
	reviewOK(t, e)
	page := su.ArchivePage{Complete: true, Objects: []su.ArchiveCandidate{discovered("a")}}
	r, e := uncertain.Discover(context.Background(), l, tr, p, page)
	if !errors.Is(e, ErrCommitUnknown) || r.Position.Revision != 0 {
		t.Fatal(r, e)
	}
	jobs, pages := scanCounts(t, f)
	if jobs != 1 || pages != 1 {
		t.Fatal("not committed fault", jobs, pages)
	}
	r, e = w.Discover(t.Context(), l, tr, p, page)
	reviewOK(t, e)
	if !r.Replay || r.Position.Revision != p.Revision+1 {
		t.Fatal("not reconciled", r)
	}
	jobs, pages = scanCounts(t, f)
	if jobs != 1 || pages != 1 {
		t.Fatal("duplicated", jobs, pages)
	}
}
func TestPGDiscoveryConcurrentSameAndDifferentPages(t *testing.T) {
	for _, different := range []bool{false, true} {
		t.Run(fmt.Sprint(different), func(t *testing.T) {
			f, w, l, tr, p := discoveryFixture(t)
			// Two synthetic connections represent competing processes. Ordinary one-writer
			// pool budget stays unchanged outside this concurrency fixture.
			w.db.SetMaxOpenConns(2)
			w.db.SetMaxIdleConns(2)
			type outcome struct {
				r ScanReceipt
				e error
			}
			results := make(chan outcome, 2)
			start := make(chan struct{})
			for i := 0; i < 2; i++ {
				go func(i int) {
					<-start
					o := discovered("a")
					if different && i == 1 {
						o = discovered("b")
					}
					r, e := w.Discover(t.Context(), l, tr, p, su.ArchivePage{Complete: true, Objects: []su.ArchiveCandidate{o}})
					results <- outcome{r, e}
				}(i)
			}
			close(start)
			replay, conflict := 0, 0
			for i := 0; i < 2; i++ {
				out := <-results
				if errors.Is(out.e, ErrScanConflict) {
					conflict++
					continue
				}
				reviewOK(t, out.e)
				if out.r.Replay {
					replay++
				}
			}
			if different {
				if conflict != 1 || replay != 0 {
					t.Fatal(replay, conflict)
				}
			} else if replay != 1 || conflict != 0 {
				t.Fatal(replay, conflict)
			}
			jobs, pages := scanCounts(t, f)
			if jobs != 1 || pages != 1 {
				t.Fatal(jobs, pages)
			}
		})
	}
}
func TestPGDiscoveryMaximumPage(t *testing.T) {
	f, w, l, tr, p := discoveryFixture(t)
	page := su.ArchivePage{Complete: true}
	for i := 0; i < 500; i++ {
		o := discovered("a")
		o.Key = wirev1.NamespacePrefix + "batch=" + fmt.Sprintf("%064x", i) + ".json"
		page.Objects = append(page.Objects, o)
	}
	r, e := w.Discover(t.Context(), l, tr, p, page)
	reviewOK(t, e)
	if r.Replay || r.Position.Revision != 2 {
		t.Fatal(r)
	}
	jobs, pages := scanCounts(t, f)
	if jobs != 500 || pages != 1 {
		t.Fatal(jobs, pages)
	}
	// Sorting a copied page must not change the caller's order or contents.
	page.Objects[0], page.Objects[499] = page.Objects[499], page.Objects[0]
	before := page.Objects[0].Key
	r, e = w.Discover(t.Context(), l, tr, p, page)
	reviewOK(t, e)
	if !r.Replay || page.Objects[0].Key != before {
		t.Fatal("order-sensitive replay or mutated input")
	}
}
