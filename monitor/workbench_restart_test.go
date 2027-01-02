package monitor

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

// Restart the monitor with a real pair of WAL files. Only the transports are
// simulated. No application process, source connection or sender is started.
func TestWorkbenchRestartPair(t *testing.T) {
	tmpl, _ := wbFixture(t)
	cfg := tmpl.cfg
	dir := t.TempDir()
	cfg.StorePath = filepath.Join(dir, "main.db")
	cfg.UsageFactsStorePath = filepath.Join(dir, "facts.db")
	cfg.StoreBackupDir = filepath.Join(dir, "backup")
	sim := &sdCountSim{}
	start := func() (*Monitor, *gin.Engine) {
		m := &Monitor{cfg: cfg, sdProvider: sim}
		if err := m.openStore(cfg.StorePath); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(m.Close)
		r := gin.New()
		m.registerWorkbenches(r)
		return m, r
	}
	m, r := start()
	old := defaultAlertConfig()
	old.SMTPPassword = wbID()
	old.SMTPHost = "smtp.invalid"
	old.Enabled = false
	if err := m.saveAlertConfig(old); err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&AlertLog{Ts: 1, Kind: "infra_cpu", Target: "fixture", Detail: "hidden"}).Error; err != nil {
		t.Fatal(err)
	}
	_, path := sdFixtureCase(t, m, r)
	p, a := sdPrepare(t, m, r, path, "link_expired", "", true)
	wbCall(t, m, r, p+"/confirm", a, nil, 202)
	_, other := sdFixtureCaseWithAlias(t, m, r, "other")
	unknown, b := sdPrepare(t, m, r, other, "success", "", true)
	key := strings.TrimPrefix(unknown, "/seedance/runs/")
	// Simulate a process loss exactly after claiming the create, before
	// persisting any reply. The recovery worker must never send this POST.
	if err := m.storeDB.Exec("UPDATE sd_run SET state='dispatching',next_poll=1 WHERE id=?", key).Error; err != nil {
		t.Fatal(err)
	}
	wbCall(t, m, r, "/alert-center/rules", acTestRule(), nil, 200)
	m.Close()
	cfg.Seedance.Enabled = false
	cfg.AlertCenter.Enabled = false
	m, r = start()
	got := m.loadAlertConfig()
	if got.Enabled || got.SMTPPassword != old.SMTPPassword {
		t.Fatal("changed legacy config")
	}
	wbCall(t, m, r, p, nil, nil, 200)
	wbCall(t, m, r, "/alert-center/overview", nil, nil, 403)
	if m.usageFactsDB.Migrator().HasTable("sd_run") || m.usageFactsDB.Migrator().HasTable("ac_rule") {
		t.Fatal("wrong database")
	}
	m.Close()
	cfg.Seedance.Enabled = true
	cfg.AlertCenter.Enabled = true
	m, r = start()
	for i := range 3 {
		m.sdPollDue(t.Context(), time.Now().Unix()+60+int64(i*60))
	}
	var out struct {
		Run   sdRun
		Steps []sdStep
	}
	wbCall(t, m, r, p, nil, &out, 200)
	if len(out.Steps) != 4 || out.Run.State != "succeeded" || out.Steps[2].Status != "queued" || out.Steps[1].Status != "running" {
		t.Fatal("timeline lost", out.Run.State, len(out.Steps))
	}
	wbCall(t, m, r, p+"/probe", gin.H{"Version": 1, "Seq": out.Run.Seq}, nil, 200)
	wbCall(t, m, r, p, nil, &out, 200)
	if out.Steps[0].HTTP != 410 || out.Run.State != "succeeded" {
		t.Fatal("delivery conflated with execution")
	}
	wbCall(t, m, r, unknown+"/confirm", b, nil, 202)
	wbCall(t, m, r, unknown, nil, &out, 200)
	if out.Run.State != "unknown" || sim.calls.Load() != 1 {
		t.Fatal("ambiguous creation repeated")
	}
	var n int64
	if err := m.storeDB.Table("ac_rule").Count(&n).Error; err != nil || n != 1 {
		t.Fatal(err, n)
	}
	w := wbRequest(m, r, "/alert-center/events?legacy=1", nil, "support", roleRoot)
	if w.Code != 200 || strings.Contains(w.Body.String(), "hidden") || !strings.Contains(w.Body.String(), "infra_cpu") {
		t.Fatal("legacy history", w.Code)
	}
}
func TestSeedanceCompareAndExecution(t *testing.T) {
	m, r := wbFixture(t)
	_, path := sdFixtureCase(t, m, r)
	p, in := sdPrepare(t, m, r, path, "failure", "", true)
	wbCall(t, m, r, p+"/confirm", in, nil, 202)
	for range 3 {
		m.sdPollDue(t.Context(), time.Now().Unix()+60)
	}
	var out struct {
		Run   sdRun
		Steps []sdStep
	}
	wbCall(t, m, r, p, nil, &out, 200)
	if out.Run.State != "failed" || out.Steps[0].HTTP != 200 || out.Steps[0].Code != "TaskFailed" {
		t.Fatal("execution confused with lookup")
	}
	before := out.Run.ID
	s := sdSpec{Mode: "retest", Parent: before, Kind: "text", Resolution: "480p", Scenario: "success", Duration: 4, Payer: "support"}
	var preview struct {
		Run           sdRun
		Digest, Nonce string
	}
	wbCall(t, m, r, path+"/preview", gin.H{"Version": 1, "After": before, "Spec": s}, &preview, 200)
	wbCall(t, m, r, "/seedance/runs/"+preview.Run.ID+"/confirm", gin.H{"Consent": true, "Version": 1, "Digest": preview.Digest, "Nonce": preview.Nonce}, nil, 202)
	for range 3 {
		m.sdPollDue(t.Context(), time.Now().Unix()+60)
	}
	var compare struct{ Conclusion string }
	wbCall(t, m, r, path+"/compare", gin.H{"Before": before, "After": preview.Run.ID}, &compare, 200)
	if !strings.Contains(compare.Conclusion, "模拟同条件") {
		t.Fatal(compare.Conclusion)
	}
	var n int64
	if err := m.storeDB.Table("sd_budget_hold").Where("state='settled'").Count(&n).Error; err != nil || n != 2 {
		t.Fatal("budget proof", n, err)
	}
}
