//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"encoding/json"
	"errors"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"strconv"
	"testing"
	"time"
)

func TestPGRetentionForeignKeysAndImmutableMetadata(t *testing.T) {
	f, w, l := retentionFixture(t)
	v := seedBuildMeta(t, f, hkScope, "retired", 25*time.Hour)
	cross := `INSERT INTO site_usage.build_holds VALUES('main',1,1797728400,1,'review','cross','owner',clock_timestamp(),clock_timestamp()+interval '1 hour',NULL,NULL)`
	rejectSQL(t, f.db, cross, "23514") // full guard refuses invisible/missing version
	// Isolate the FK assertion as well; restore the guard before further tests.
	execSQL(t, f.db, "ALTER TABLE site_usage.build_holds DISABLE TRIGGER guard_build_hold")
	rejectSQL(t, f.db, cross, "23503")
	execSQL(t, f.db, "ALTER TABLE site_usage.build_holds ENABLE TRIGGER guard_build_hold")
	rejectSQL(t, f.db, "UPDATE site_usage.builds SET fact_digest=decode(repeat('01',32),'hex')", "23514")
	rejectSQL(t, f.db, "DELETE FROM site_usage.builds", "23514")
	failed := seedBuildMeta(t, f, hkScope, "failed", 25*time.Hour)
	rejectSQL(t, f.db, "UPDATE site_usage.hour_state SET current_gen="+strconv.FormatInt(failed.Generation, 10)+" WHERE site_id='aliyun-hk'", "23514")
	other := v
	other.Scope = su.Scope{SiteID: su.MainSite, SourceEpoch: 1}
	if e := w.HoldVersions(context.Background(), l, []VersionRef{other}, holdSpec()); !errors.Is(e, ErrVersionReference) {
		t.Fatal(e)
	}
	rejectSQL(t, f.db, `INSERT INTO site_usage.gc_runs(site_id,source_epoch,run_id,dry_run,policy_rev,deleted_rows) VALUES('aliyun-hk',1,'not_a_preview',true,'policy',1)`, "23514")
}
func TestPGGCPreviewPlanHasBoundedKeyWindows(t *testing.T) {
	f, w, _ := retentionFixture(t)
	seedBuildMeta(t, f, hkScope, "failed", 25*time.Hour)
	var raw []byte
	reviewOK(t, w.db.QueryRowContext(context.Background(), "EXPLAIN(FORMAT JSON,COSTS OFF) "+gcPreviewSQL, "aliyun-hk", int64(1), 11, "", int64(0), int64(0)).Scan(&raw))
	var tree any
	reviewOK(t, json.Unmarshal(raw, &tree))
	limits := 0
	names := map[string]bool{}
	var walk func(any)
	walk = func(x any) {
		switch v := x.(type) {
		case map[string]any:
			if v["Node Type"] == "Limit" {
				limits++
			}
			if n, ok := v["CTE Name"].(string); ok {
				names[n] = true
			}
			for _, child := range v {
				walk(child)
			}
		case []any:
			for _, child := range v {
				walk(child)
			}
		}
	}
	walk(tree)
	if limits < 3 || !names["bw"] || !names["dw"] {
		t.Fatal("unbounded plan shape", string(raw))
	}
	t.Logf("synthetic metadata EXPLAIN: bounded Limit nodes=%d; CTEs=%v (not production latency evidence)", limits, names)
}
