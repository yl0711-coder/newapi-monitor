package monitor

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
)

const weekDebtors = "source_epoch='source-test' AND log_id BETWEEN 11800001 AND 11802000"

func weekSeedDebt(t *testing.T, m *Monitor, base time.Time) {
	t.Helper()
	db := m.tokenMeterStore()
	// Isolated synthetic fixture only. No changes to source cursors, counts or watermarks.
	q := db.Exec("UPDATE token_meter_observations SET checked_at=0,first_checked_at=0,link_status='pending',check_hash='',next_phase=0,next_check_at=created_at+30 WHERE "+weekDebtors+" AND log_id<=11801000 AND checked_at>0 AND created_at<?", base.Unix()-86400)
	rvCheck(t, q.Error)
	if q.RowsAffected != 1000 {
		t.Fatal("first queue not seeded")
	}
	q = db.Exec("UPDATE token_meter_observations SET next_phase=3,next_check_at=created_at+86401 WHERE "+weekDebtors+" AND log_id>11801000 AND checked_at>0 AND created_at<?", base.Unix()-86401)
	rvCheck(t, q.Error)
	if q.RowsAffected != 1000 {
		t.Fatal("repeat queue not seeded")
	}
	weekCheckDebt(t, m, -1, base)
}
func weekCheckDebt(t *testing.T, m *Monitor, i int, base time.Time) {
	t.Helper()
	var first, repeat, old int64
	rvCheck(t, m.tokenMeterStore().Raw("SELECT COUNT(*) FILTER(WHERE checked_at=0),COUNT(*) FILTER(WHERE checked_at>0), COALESCE(MIN(created_at),0) FROM token_meter_observations WHERE "+weekDebtors+" AND next_check_at<=?", base.Unix()+int64(60*i+55)).Row().Scan(&first, &repeat, &old))
	if old > 0 {
		old = base.Unix() + int64(60*i) - old
	}
	t.Logf("debt minute=%d historic_first=%d historic_repeat=%d oldest_s=%d", i+1, first, repeat, old)
	if i < 0 && (first != 1000 || repeat != 1000) || i >= 0 && first+repeat >= 2000 || i >= 4 && first+repeat != 0 {
		t.Fatal("historic debt not recovered")
	}
}

type weekInventory struct {
	States                                    map[string]TokenMeterState
	N, Health, Reports, Findings, FactsTables int64
	Sample                                    TokenMeterObservation
}

func weekInventoryAt(t *testing.T, db, facts *gorm.DB) weekInventory {
	t.Helper()
	var x weekInventory
	var e error
	x.States, e = tokenMeterStates(db, "source-test")
	rvCheck(t, e)
	rvCheck(t, db.Raw("SELECT count(*) FROM token_meter_observations").Scan(&x.N).Error)
	rvCheck(t, db.Raw("SELECT sum(n) FROM token_meter_health_counts").Scan(&x.Health).Error)
	rvCheck(t, db.Raw("SELECT sum(n) FROM token_meter_observation_counts").Scan(&x.Reports).Error)
	rvCheck(t, db.Raw("SELECT count(*) FROM token_meter_findings").Scan(&x.Findings).Error)
	rvCheck(t, facts.Raw("SELECT count(*) FROM sqlite_master WHERE type='table'").Scan(&x.FactsTables).Error)
	rvCheck(t, db.Where("source_epoch=? AND log_id=?", "source-test", 100001).Take(&x.Sample).Error)
	_, e = tokenUsageSnapshot(x.Sample.UsageJSON)
	rvCheck(t, e)
	if x.N != weekHistory+8631-14328 || x.N != x.Health || x.N != x.Reports || x.Findings < weekMinutes || x.Sample.CheckedAt == 0 || x.FactsTables < 1 {
		t.Fatal("incomplete inventory", x.N, x.Health, x.Reports, x.Findings, x.FactsTables)
	}
	t.Logf("rows=%d health=%d report=%d findings=%d facts_tables=%d live=%d assessed=%d", x.N, x.Health, x.Reports, x.Findings, x.FactsTables, x.States["live"].Through, x.States["assess"].Through)
	return x
}

func TestTokenMeterWeekRestart(t *testing.T) {
	if dir := os.Getenv("WB_PAGES_COPY"); dir != "" {
		t.Run("shared-pages", func(t *testing.T) { weekPageReplay(t, dir) })
		return
	}
	dir := os.Getenv("WB_RESTART_DIR")
	if dir == "" {
		t.Skip("requires isolated restored pair")
	}
	if _, err := os.Stat(filepath.Join(dir, "week.fixture")); err != nil {
		t.Fatal("not a fixture")
	}
	open := func(name string) *gorm.DB {
		db, err := gorm.Open(sqlite.Open(filepath.Join(dir, name)+"?mode=ro&immutable=1"), &gorm.Config{})
		rvCheck(t, err)
		raw, err := db.DB()
		rvCheck(t, err)
		t.Cleanup(func() { _ = raw.Close() })
		return db
	}
	original := weekInventoryAt(t, open("week.db"), open("facts.db"))
	path := filepath.Join(dir, "recovered")
	main, facts := filepath.Join(path, "week.db"), filepath.Join(path, "facts.db")
	for _, file := range []string{main, facts} {
		if _, err := os.Stat(file); err != nil {
			t.Fatal(err)
		}
	}
	m := &Monitor{}
	defer m.Close()
	m.cfg.UsageFactsStorePath = facts
	m.cfg.StoreBackupDir = filepath.Join(path, "startup")
	m.cfg.StoreBackupEnabled = true
	m.cfg.UsageFactsHistorySourceEpoch = "source-test"
	started := time.Now()
	rvCheck(t, m.openStore(main))
	t.Logf("restart=%s", time.Since(started))
	got := weekInventoryAt(t, m.storeDB, m.usageFactsDB)
	if !reflect.DeepEqual(original, got) {
		t.Fatal("restored state or evidence changed")
	}
}

// In a cgroup namespace the root is the container. A native Linux
// test process must check its own cgroup rather than the host root.
func weekMemoryFile(name string) string {
	b, _ := os.ReadFile("/proc/self/cgroup")
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, "0::/") && !strings.Contains(line, "..") {
			return filepath.Join("/sys/fs/cgroup", strings.TrimPrefix(line, "0::/"), name)
		}
	}
	return filepath.Join("/sys/fs/cgroup", name)
}

// Use a disposable completed stream copy, never either backup member. Read
// the signed-in default views while publishing two further closed windows.
func weekPageReplay(t *testing.T, dir string) {
	if weekLimit() != "536870912" || os.Getenv("WB_RESTART_DIR") != "" {
		t.Fatal("requires an isolated stream copy under the acceptance limit")
	}
	_, err := os.Stat(filepath.Join(dir, "week.fixture"))
	rvCheck(t, err)
	m := newTestMonitor(t)
	defer m.Close()
	db, err := m.storeDB.DB()
	rvCheck(t, err)
	rvCheck(t, db.Close())
	c := &m.cfg
	// This test creates a separate, fresh Usage store, as in the mixed run.
	// The recovered pair and all migration checks belong to the restart test.
	c.StorePath, c.UsageFactsStorePath = filepath.Join(dir, "week.db"), filepath.Join(t.TempDir(), "facts.db")
	c.SessionSecret, c.UsageFactsHistorySourceEpoch = randomSecret(), "source-test"
	c.GroupGovernanceEnabled, c.CapacityEnabled, c.StabilityEnabled, c.AlertsDisabled = true, true, true, true
	c.TokenMeterEnabled, c.TokenMeterMaxObservations = true, 5000000
	c.AlertCenter = AlertCenterSettings{Enabled: true, Environment: "test", Evaluate: true, RetentionDays: 30}
	m.storeDB, err = gorm.Open(sqlite.Open(c.StorePath+"?mode=rw&_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"), &gorm.Config{})
	rvCheck(t, err)
	rvCheck(t, m.openUsageFactsStore(c.UsageFactsStorePath, false))
	enableTestNginxEvidence(t, m)
	cur := CloudWatchPreRouteCursor{}
	rvCheck(t, m.storeDB.First(&cur, "id=?", cloudWatchPreRouteCursorID).Error)
	m.prodDB = newFakeProdDB(t)
	m.usageDayExpr = usageDayExprSQLite
	m.usageCache = newUsageResultCacheForTest(newMemoryByteCacheStore(), 32, 1<<20)
	g := CustomerGroup{Name: "fixture readback", PortalEmail: "readback@example.test"}
	rvCheck(t, m.storeDB.Create(&g).Error)
	rvCheck(t, m.storeDB.Create(&TrackedUser{UserID: 42, GroupID: g.ID, Username: "readback"}).Error)
	_, err = m.prodDB.Exec("ALTER TABLE logs ADD COLUMN ip TEXT DEFAULT ''; ALTER TABLE logs ADD COLUMN upstream_request_id TEXT DEFAULT ''; CREATE TABLE channels (id INTEGER PRIMARY KEY,name TEXT); INSERT INTO channels VALUES(7,'fixture'); INSERT INTO users(id,username,email,quota,used_quota) VALUES(42,'readback','readback@example.test',500000,10000)")
	rvCheck(t, err)
	admin, portal := gin.New(), gin.New()
	m.RegisterRoutes(admin)
	m.RegisterPortalRoutes(portal)
	stamp := time.Now().Unix()
	root := &http.Cookie{Name: sessionCookie, Value: m.signSession("local-review", roleRoot, stamp)}
	user := &http.Cookie{Name: portalSessionCookie, Value: m.signPortalSession(g.ID, g.PortalAuthVer, stamp)}
	for i := range 2 {
		now := time.Unix(cur.ThroughTs+60, 0)
		_, err = m.prodDB.Exec("INSERT INTO logs(id,user_id,created_at,type,model_name,channel_id,quota,prompt_tokens,completion_tokens,request_id,other) VALUES(?,42,?,2,'model-a',7,120,100,10,'fixture',?),(?,42,?,2,'model-a',7,120,100,10,'recent',?)", 30000000+i, now.Unix()-30, tokenMeterPriceFixture, 40000000+i, stamp-60, tokenMeterPriceFixture)
		rvCheck(t, err)
		t.Run([]string{"first", "refresh"}[i], func(t *testing.T) {
			done := make(chan struct{})
			go func() {
				defer close(done)
				for _, p := range []string{"/customer-health/report", "/model-statistics/report", "/logchain/requests", "/alerts/rejections", "/alert-center/overview", "/group-governance/report", "/stability/report", "/usage/matrix", "/usage/facts-status", "/usage-logs/list", "/api/overview", "/api/logs", "/anomalies/token/health", "/anomalies/token/detection/health"} {
					handler, ck := admin, root
					if strings.HasPrefix(p, "/api/") {
						handler, ck = portal, user
					}
					start := time.Now()
					w := portalDo(handler, http.MethodGet, p, "", ck)
					t.Logf("page=%s status=%d elapsed=%v size=%d", p, w.Code, time.Since(start), w.Body.Len())
					if w.Code != 200 || !json.Valid(w.Body.Bytes()) || strings.Contains(w.Body.String(), `"success":false`) {
						t.Errorf("page %s failed: %.150s", p, w.Body.String())
					}
				}
			}()
			defer func() { <-done }()
			mixedWorkerTurn(t, m, now, &cur)
		})
		states, err := tokenMeterStates(m.tokenMeterStore(), "source-test")
		rvCheck(t, err)
		t.Logf("target=%d pre_route=%d live=%d assessed=%d", now.Unix(), cur.ThroughTs, states["live"].Through, states["assess"].Through)
		if cur.ThroughTs != now.Unix() || states["live"].Through != now.Unix() {
			t.Fatal("readback interrupted ingestion")
		}
	}
}
