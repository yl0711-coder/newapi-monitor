package monitor

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

// Compare the fast population with the full row classifier on an unaligned
// three-minute interval. Two findings hide observations in this same range.
func TestTokenMeterReportReadParity(t *testing.T) {
	t.Run("deadline", tokenMeterReportBudgetFailure)
	t.Run("population", tokenMeterReportReadParity)
}

func tokenMeterReportReadParity(t *testing.T) {
	f := tokenWebFixture(t)
	db := f.m.storeDB
	const n = 1432
	start := f.at - 90
	rvCheck(t, db.Exec(`WITH RECURSIVE ids(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM ids WHERE i<?)
    INSERT INTO token_meter_observations(source_epoch,log_id,created_at,user_id,channel_id,group_name,model,unit,subject,quota_per_unit,checked_at,next_check_at,assessment_json)
    SELECT 'fixture',10000+i,?+(i-1)/8,17+i%3,8,'group','model-a','USD','wallet',500000,CASE WHEN i%7=0 THEN 0 ELSE ? END,?,
      CASE WHEN i%3=0 THEN '{"usage_format":"unavailable","data_gap":"hit"}' ELSE '{"usage_format":"clear","data_gap":"clear"}' END FROM ids`, n, start, f.at, f.at+30).Error)
	q := tokenMeterFilter{SourceEpoch: "fixture", From: start, To: start + 180, Limit: 50}
	checked := 0
	for _, filter := range []tokenMeterFilter{{}, {Status: "candidate"}, {Status: "pending"}, {Status: "not_hit"}, {Status: "insufficient"}, {Rule: "telemetry_gap"}, {Method: tokenActual}, {UserID: 17}, {UserID: 18, Group: "group", Model: "model-a", ChannelID: 8}, {Unit: "USD", Subject: "wallet", QuotaPerUnit: "500000"}} {
		filter.From, filter.To, filter.SourceEpoch = q.From, q.To, q.SourceEpoch
		sql, args := tokenMeterSQL(filter, nil, tokenPopulationSQL)
		var full []tokenMeterResultRow
		rvCheck(t, db.Raw(sql, args...).Scan(&full).Error)
		_, _, nav, err := tokenMeterReportCounts(db, filter, f.at+45)
		rvCheck(t, err)
		selected := nav.Total
		if filter.Status != "" {
			selected = nav.Counts[filter.Status]
		}
		if selected != len(full) || selected == 0 || checked == 0 && selected != n+4 {
			t.Fatalf("wrong population %v selected=%d full=%d", filter, selected, len(full))
		}
		sources := tokenMeterPageSources(filter, nav, selected)
		got, err := tokenMeterReadPopulation(db, filter, nav.ObservationSignatures, sources)
		rvCheck(t, err)
		totals := func(rows []tokenMeterResultRow) []any {
			amounts, calc := tokenMeterAmounts(rows)
			dims, unique := tokenMeterBreakdown(rows, true)
			redacted, limited := tokenMeterBreakdown(rows, false)
			return []any{len(rows), amounts, calc, dims, unique, redacted, limited}
		}
		if !reflect.DeepEqual(totals(full), totals(got)) {
			t.Fatal("summary diverged", filter)
		}
		checked++
	}
	t.Logf("raw reference rows=%d filters=%d", n+4, checked)
	tokenReportReadPlans(t, f, q)
}

func tokenReportReadPlans(t *testing.T, f *tokenMeterWebFixture, q tokenMeterFilter) {
	t.Helper()
	db := f.m.storeDB
	type query struct {
		sql  string
		args []any
	}
	var captured []query
	rvCheck(t, db.Callback().Row().Before("gorm:row").Register("report:actual-sql", func(tx *gorm.DB) {
		sql := tx.Statement.SQL.String()
		if strings.Contains(sql, "token_meter_observations o WHERE") && strings.Contains(sql, "token_meter_findings f LEFT JOIN") {
			captured = append(captured, query{sql, append([]any(nil), tx.Statement.Vars...)})
		}
	}))
	w := f.request(t, "detection/query", f.root, "", q, 200)
	rvCheck(t, db.Callback().Row().Remove("report:actual-sql"))
	t.Logf("report sample=0 %s", w.Header().Get("Server-Timing"))
	if len(captured) != 3 {
		t.Fatalf("expected counts, summary and list queries, got %d", len(captured))
	}
	for i, c := range captured {
		var details []struct{ Detail string }
		rvCheck(t, db.Raw("EXPLAIN QUERY PLAN "+c.sql, c.args...).Scan(&details).Error)
		plan := fmt.Sprint(details)
		t.Logf("phase=%s plan=%s", []string{"counts", "summary", "list"}[i], plan)
		for _, idx := range []string{"idx_tm_report_obs", "idx_tm_report_finding"} {
			if !strings.Contains(plan, idx) {
				t.Fatal("missing indexed time range", idx)
			}
		}
	}
	for i := 1; i <= 5; i++ {
		w = f.request(t, "detection/query", f.root, "", q, 200)
		t.Logf("report sample=%d %s", i, w.Header().Get("Server-Timing"))
	}
}

func tokenMeterReportBudgetFailure(t *testing.T) {
	f := tokenWebFixture(t)
	db := f.m.storeDB
	const name = "report:deadline"
	var observed time.Duration
	rvCheck(t, db.Callback().Row().Before("gorm:row").Register(name, func(tx *gorm.DB) {
		if !strings.Contains(tx.Statement.SQL.String(), "WITH compact AS") {
			return
		}
		ctx := tx.Statement.Context
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > 4*time.Second {
			t.Fatal("missing four-second report budget")
		}
		observed = time.Until(deadline)
		<-ctx.Done()
	}))
	w := f.request(t, "detection/query", f.root, "", gin.H{"from": f.at - 100, "to": f.at + 10}, 503)
	rvCheck(t, db.Callback().Row().Remove(name))
	timing := w.Header().Get("Server-Timing")
	t.Logf("remaining=%s timing=%s", observed, timing)
	if observed <= 0 || !strings.Contains(timing, "counts;dur=") || strings.Contains(timing, "summary;dur=") || !strings.Contains(w.Body.String(), "覆盖未知") {
		t.Fatal("incorrect timeout attribution", timing, w.Body.String())
	}
	f.request(t, "detection/query", f.root, "", gin.H{"from": f.at - 100, "to": f.at + 10}, 200)
}
