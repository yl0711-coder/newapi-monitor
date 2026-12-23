//go:build siteusage_pgtest

package pgstore

import (
	"errors"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"testing"
	"time"
)

// Compare persisted state, not merely "error != nil". All input is synthetic.
func intakeStateSnapshot(t *testing.T, f *accessFixtureState) string {
	t.Helper()
	var s string
	reviewOK(t, f.db.QueryRow(`SELECT jsonb_build_object(
 'jobs',(SELECT jsonb_agg(to_jsonb(j) ORDER BY object_key) FROM site_usage.ingest_jobs j),
 'events',(SELECT count(*) FROM site_usage.events),
 'receipts',(SELECT count(*) FROM site_usage.imports),
 'accounts',(SELECT count(*) FROM site_usage.accounts),
 'tokens',(SELECT count(*) FROM site_usage.token_refs),
 'channels',(SELECT count(*) FROM site_usage.channel_refs),
 'hours',(SELECT jsonb_agg(to_jsonb(h) ORDER BY hour_start) FROM site_usage.hour_state h),
 'views',(SELECT jsonb_agg(to_jsonb(v)) FROM site_usage.view_state v),
 'conflicts',(SELECT count(*) FROM site_usage.ingest_conflicts),
 'rejections',(SELECT count(*) FROM site_usage.ingest_rejections),
 'dispositions',(SELECT count(*) FROM site_usage.conflict_dispositions))::text`).Scan(&s))
	return s
}
func TestPGImportAllTaskStatesAndOperations(t *testing.T) {
	for _, state := range []string{"pending", "retry", "in_flight", "imported", "quarantined"} {
		for _, op := range []string{"claim", "import", "retry", "reject"} {
			t.Run(state+"/"+op, func(t *testing.T) {
				f, w, l, tr, _ := discoveryFixture(t)
				c, ev := discoverImport(t, w, l, tr, testArchive(t, tr, importBatches(t)[0]))
				switch state {
				case "pending":
					p, e := w.ScanPosition(t.Context(), l, tr)
					reviewOK(t, e)
					_, e = w.Discover(t.Context(), l, tr, p, su.ArchivePage{Complete: true, Objects: []su.ArchiveCandidate{{Key: c.Key, Size: c.Size, ETag: "changed", ModifiedAt: c.ModifiedAt}}})
					reviewOK(t, e)
				case "retry":
					reviewOK(t, w.RetryImport(t.Context(), l, c, time.Hour))
				case "imported":
					_, e := w.Import(t.Context(), l, c, ev)
					reviewOK(t, e)
				case "quarantined":
					reviewOK(t, w.RejectImport(t.Context(), l, c))
				}
				before := intakeStateSnapshot(t, f)
				var e error
				switch op {
				case "claim":
					var got ImportClaim
					got, e = w.ClaimImport(t.Context(), l, tr, c.Key, c.Observation, false)
					if e == nil && got != c {
						t.Fatal("idempotent in-flight claim changed", got, c)
					}
				case "import":
					var got ImportResult
					got, e = w.Import(t.Context(), l, c, ev)
					if e != nil && (got.Inserted != 0 || got.Receipt.BatchID != "" || len(got.DirtyHours) > 0) {
						t.Fatal("error returned success", got)
					}
					if state == "imported" && e == nil && (!got.Replay || got.Inserted != 0) {
						t.Fatal(got)
					}
				case "retry":
					e = w.RetryImport(t.Context(), l, c, time.Hour)
				case "reject":
					e = w.RejectImport(t.Context(), l, c)
				}
				allowed := state == "in_flight" || state == "imported" && op == "import" || state == "quarantined" && op == "reject"
				if allowed {
					reviewOK(t, e)
				} else if !errors.Is(e, ErrImportJob) {
					t.Fatal("unexpected acceptance", e)
				}
				after := intakeStateSnapshot(t, f)
				if (!allowed || state == "imported" && op == "import" || state == "quarantined" && op == "reject" || op == "claim") && after != before {
					t.Fatal("refusal/replay mutated persistent state", before, after)
				}
			})
		}
	}
}
