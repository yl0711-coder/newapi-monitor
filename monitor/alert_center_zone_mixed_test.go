package monitor

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

// Same synthetic sources and three files on each side of the switch.
// Evaluate while backing up; verify both foreground totals and restored rules.
func checkZoneMixed(t *testing.T) {
	for _, on := range []bool{false, true} {
		t.Run(fmt.Sprint(on), func(t *testing.T) {
			paths := newTokenMeterStorePaths(t)
			m := openTokenMeterTestStore(t, paths, paths.meter)
			defer closeTokenMeterTestStore(t, m)
			db, counts := newCountingFakeProdDB(t)
			m.prodDB = db
			m.usageDayExpr = usageDayExprSQLite
			m.cfg.SessionSecret = randomSecret()
			m.cfg.StoreBackupEnabled = true
			m.cfg.StoreBackupDir = t.TempDir()
			m.cfg.StoreBackupRetention = 2
			m.cfg.RetentionDays = 7
			m.cfg.BackgroundSourceMinStartIntervalMS = 1
			m.cfg.GroupGovernanceEnabled = true
			m.cfg.TokenMeterEnabled = true
			m.cfg.UsageFactsHistorySourceEpoch = "fixture"
			m.cfg.AlertCenter = AlertCenterSettings{Environment: "test", Enabled: true, Evaluate: on, RetentionDays: 30}
			now := chTestNow().Truncate(time.Minute).Add(customerHealthSourceFinalizeDelay)
			ts := now.Unix()
			chSeedCompleteTodaySource(t, m, now)
			chSeedCompany(t, m, "sample", 1)
			seedZoneMoney(t, m, now)
			bucket := min(metricFinalizeTarget(ts), customerHealthSourceFinalizedThrough(now)) - 60
			rvCheck(t, m.storeDB.Create(&CapacityUserMinuteSample{BucketTs: bucket, UserID: 1, ChannelID: 7, ModelName: "m", Grp: "g", TrafficClassVersion: stabilityTrafficClassificationVersion, Success: 80, Failed: 20, CustomerHealthFailed: 20, Quota: quotaPerUSD, CustomerHealthVersion: customerHealthStabilityPolicyVersion}).Error)
			for _, row := range zoneRows(ts) {
				_, err := db.Exec("INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,content,username) VALUES(?,?,?,?,5,?,?,?)", row.ID, row.UserID, row.ChannelID, row.CreatedAt, row.ModelName, row.Content, row.Username)
				rvCheck(t, err)
			}
			for i := range 24 {
				_, err := db.Exec("INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,quota,prompt_tokens,completion_tokens,other) VALUES(?,42,7,?,2,'model-a',120,100,10,?)", i+500, ts-700, tokenMeterPriceFixture)
				rvCheck(t, err)
			}
			for _, key := range acZoneNames {
				z := acZoneDefault(key)
				z.Enabled = true
				if z.Triggers != nil {
					z.Triggers.Page.Enabled = true
				}
				zoneTestRule(t, m, z, key, ts)
			}
			zonePause(t, m, ts)
			zonePut(t, m, ts, 3001, 1, true)
			stop := tokenMeterChannelProbe(t, m)
			defer stop()
			r := gin.New()
			m.RegisterRoutes(r)
			ctx := t.Context()
			_, err := m.scanTokenMeterPage(ctx, "ingest", now, 500)
			rvCheck(t, err)
			_, err = m.assessTokenMeter(ctx, now)
			rvCheck(t, err)
			type result struct {
				path string
				err  error
			}
			saved := make(chan result, 1)
			go func() { path, err := m.createStoreBackupSet(ctx, time.Now(), true, true); saved <- result{path, err} }()
			durations := map[string][]int64{}
			sample := func(key string, fn func()) {
				start := time.Now()
				fn()
				durations[key] = append(durations[key], time.Since(start).Microseconds())
			}
			var reads int64
			for i := range 6 {
				tick := now.Add(time.Duration(i) * time.Second)
				before := counts.logs.Load()
				sample("eval", func() {
					m.acEvaluate(ctx, tick)
				})
				reads += counts.logs.Load() - before
				sample("channels", func() {
					w := wbRequest(m, r, "/channels/report?hours=24", nil, "fixture", roleRoot)
					var rep ChannelManagementReport
					rvCheck(t, json.Unmarshal(w.Body.Bytes(), &rep))
					var n int64
					for _, v := range rep.Domains {
						n += v.Usage.Requests
					}
					if n != 24000 || w.Code != 200 {
						t.Fatal("channel count", n)
					}
				})
				sample("maintenance", func() {
					report, err := m.buildCustomerHealthReport(ctx, tick)
					rvCheck(t, err)
					if len(report.Rows) != 1 || report.Rows[0].Total != 100 || report.Rows[0].StabilityPct == nil || *report.Rows[0].StabilityPct != 80 {
						t.Fatal("company drift", report.Collection)
					}
					row := report.Rows[0]
					if row.CompanyBalance.State != "low" || row.SpendPattern.Decision != "hit" || !row.SpendPattern.Low {
						t.Fatal("page and triggers disagree", row.CompanyBalance.State, row.SpendPattern.Decision)
					}
				})
				sample("model", func() {
					report, err := m.buildModelStatisticsReport(ctx, "24h", tick)
					rvCheck(t, err)
					if len(report.Models) != 1 || report.Models[0].RoutedRequests != 100 {
						t.Fatal("routed totals", len(report.Models))
					}
				})
				sample("usage", func() {
					report, err := m.computeUsageStats(ctx, []int64{42}, ts-3600, ts, 0)
					rvCheck(t, err)
					if report.Summary.ConsumeQuota != 2880 {
						t.Fatal("usage", report.Summary.ConsumeQuota)
					}
				})
				sample("governance", func() {
					report, err := m.loadGroupGovernanceRealtime(ctx)
					rvCheck(t, err)
					if len(report.Actions) != 1 {
						t.Fatal("pause drift")
					}
				})
				sample("logchain", func() {
					rows, _, err := m.queryLogChain(ctx, logChainScope{FromTs: ts - 600, ToTs: ts, Anomaly: anomalyErrAnom, Limit: 100}, nil)
					rvCheck(t, err)
					if len(rows) != 7 {
						t.Fatal("log count", len(rows))
					}
				})
				stats, err := m.runLocalWriteWithStats(ctx, localWriteNormal, func(tx *gorm.DB) error { return tx.Exec("UPDATE ac_zone SET updated=updated WHERE env='test'").Error })
				rvCheck(t, err)
				durations["queue"] = append(durations["queue"], stats.Queue.Microseconds())
				durations["tx"] = append(durations["tx"], (stats.Begin + stats.Body + stats.Finish).Microseconds())
				if stats.Attempts != 1 {
					t.Fatal("unexpected retries", stats.Attempts)
				}
			}
			for name, values := range durations {
				slices.Sort(values)
				t.Logf("%s n=%d p95_us=%d max_us=%d", name, len(values), values[(len(values)*95+99)/100-1], values[len(values)-1])
			}
			var events []acEvent
			rvCheck(t, m.storeDB.Table("ac_event").Where("status='active'").Find(&events).Error)
			byKind := map[string]int{}
			for _, event := range events {
				byKind[event.Kind]++
			}
			var state TokenMeterState
			rvCheck(t, m.tokenMeterStore().Where("task='assess'").Take(&state).Error)
			var n int64
			rvCheck(t, m.tokenMeterStore().Table("token_meter_observations").Count(&n).Error)
			var queued int64
			rvCheck(t, m.storeDB.Table("ac_delivery").Where("state IN ('pending','sending','leased')").Count(&queued).Error)
			if queued != 0 {
				t.Fatal("unexpected external backlog", queued)
			}
			t.Logf("eval_reads=%d failures=%d active=%v obs=%d assessment_lag=%ds queued=%d source_pool_wait_us=%d", reads, m.acFailures.Load(), byKind, n, ts-state.Through, queued, db.Stats().WaitDuration.Microseconds())
			if n != 24 || m.acFailures.Load() != 0 || !on && (reads != 0 || len(events) != 0) {
				t.Fatal("shared impact")
			}
			if on && (reads == 0 || byKind["token"] < 1 || byKind["errors"] != 5 || byKind["pause"] != 1 || byKind["stability"] != 1 || byKind["balance"] != 1 || byKind["spend"] != 1) {
				t.Fatal("source parity", byKind)
			}
			backup := <-saved
			rvCheck(t, backup.err)
			dest := t.TempDir()
			rvCheck(t, RestoreStoreBackupSet(ctx, backup.path, dest, "main.db", "facts.db"))
			p := tokenMeterStorePaths{filepath.Join(dest, "main.db"), filepath.Join(dest, "facts.db"), filepath.Join(dest, tokenMeterStoreFile)}
			fresh := openTokenMeterTestStore(t, p, p.meter)
			defer closeTokenMeterTestStore(t, fresh)
			rules, err := acListRules(fresh.storeDB, "test", true)
			rvCheck(t, err)
			if len(rules) != 8 || tokenMeterTableCount(t, fresh.tokenMeterDB, "token_meter_observations") != 24 {
				t.Fatal("restore")
			}
		})
	}
}

func seedZoneMoney(t *testing.T, m *Monitor, now time.Time) {
	t.Helper()
	today, target := customerHealthSourceRange(now)
	for age := int64(0); age < customerMoneyDays; age++ {
		day := today - age*86400
		end, amt := day+86400, int64(100*quotaPerUSD)
		if age == 0 {
			end = target - target%customerMoneyStep
			amt = quotaPerUSD
		}
		rvCheck(t, m.storeDB.Create(&CustomerHealthMoneyDay{UserID: 1, DayTs: day, ThroughTs: end, Version: customerMoneyVersion}).Error)
		rvCheck(t, m.storeDB.Create(&CustomerHealthMoneyBucket{UserID: 1, BucketTs: day + 3600, SpendQuota: amt}).Error)
	}
	q := int64(4999 * quotaPerUSD / 100)
	rvCheck(t, m.storeDB.Create(&CustomerHealthBalance{UserID: 1, Quota: &q, State: "current", ActiveChecked: true, CapturedAt: now.Unix(), AttemptedAt: now.Unix()}).Error)
}
