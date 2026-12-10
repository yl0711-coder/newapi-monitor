package monitor

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

func TestTokenMeterRulePolicyRestartAndRevision(t *testing.T) {
	dir := t.TempDir()
	cfg := Settings{StorePath: filepath.Join(dir, "main.db"), UsageFactsStorePath: filepath.Join(dir, "usage-facts.db"), StoreBackupDir: filepath.Join(dir, "recovery"), LocalSnapshotOnly: true, AlertsDisabled: true, UsageFactsHistorySourceEpoch: "offline-rules"}
	if err := os.Mkdir(cfg.StoreBackupDir, 0700); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{cfg.StorePath, cfg.UsageFactsStorePath} {
		db, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = db.Exec("CREATE TABLE fixture (id INTEGER PRIMARY KEY)"); err != nil {
			t.Fatal(err)
		}
		if err = db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := PrepareCompressedMigrationSnapshot(t.Context(), cfg.StorePath, cfg.UsageFactsStorePath, cfg.StoreBackupDir, cfg.StorePath, cfg.UsageFactsStorePath); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{cfg.StorePath, cfg.UsageFactsStorePath} {
		if err := VerifyStoreIntegrityForMaintenance(t.Context(), path); err != nil {
			t.Fatal(err)
		}
	}
	m, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	now := time.Now()
	at := now.Unix() - 7500
	epoch := cfg.UsageFactsHistorySourceEpoch
	str := func(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }
	stream := false
	size, status := int64(8000), 200
	var obs []TokenMeterObservation
	for i := int64(1); i <= 67; i++ {
		prompt, user := int64(1000), i+100
		if i < 4 || i == 67 {
			user = 1
		}
		if i == 67 {
			prompt = 50000
		}
		quota := prompt + 20
		raw := tokenMeterSourceRow{id: i, at: at + i, user: sql.NullInt64{Int64: user, Valid: true}, channel: sql.NullInt64{Int64: i, Valid: true}, model: str("text-model"), group: str("default"), prompt: str(fmt.Sprint(prompt)), output: str("10"), quota: &quota, stream: &stream, other: []byte(tokenMeterPriceFixture)}
		o := m.tokenMeterObservation(epoch, raw, at+80)
		o.FirstCheckedAt = at + 80
		if user == 1 {
			edge := tokenMeterEntry{Status: "linked", Mode: "verified", Route: o.Route, HTTP: &status, Bytes: &size, LengthState: "valid", Encoding: "identity"}
			o.LinkStatus = edge.Status
			o.EdgeJSON = tokenMeterProjectionJSON(edge)
		}
		obs = append(obs, o)
	}
	if err = m.storeDB.CreateInBatches(obs, 30).Error; err != nil {
		t.Fatal(err)
	}
	if err = m.storeDB.Create(&TokenMeterState{Task: "ingest", SourceEpoch: epoch, CoverageFrom: at, Through: at + 100}).Error; err != nil {
		t.Fatal(err)
	}
	tokenMeterDrain(t, m, now)
	check := func(m *Monitor, rev int64, risk bool, minInput int64) {
		t.Helper()
		var current []TokenMeterFinding
		if err := m.storeDB.Where("source_epoch=? AND log_id=67 AND current=1", epoch).Find(&current).Error; err != nil || len(current) != 1 {
			t.Fatalf("current identities=%d err=%v", len(current), err)
		}
		var frozen struct {
			RuleConfig tokenMeterRulePolicy `json:"rule_config"`
		}
		if json.Unmarshal([]byte(current[0].EvidenceJSON), &frozen) != nil || frozen.RuleConfig.MinInput != minInput || frozen.RuleConfig.InputMultiple != 5 || frozen.RuleConfig.MinHistorical != 20 || frozen.RuleConfig.Fingerprint != m.tokenMeterRulePolicy(epoch).Fingerprint || current[0].Revision != rev || current[0].Risk != risk {
			t.Fatalf("revision=%d risk=%t policy=%+v", current[0].Revision, current[0].Risk, frozen.RuleConfig)
		}
	}
	check(m, 1, true, 20000)
	if err = m.storeDB.Model(&TokenMeterObservation{}).Where("source_epoch=? AND log_id=67", epoch).Update("next_check_at", int64(math.MaxInt64)).Error; err != nil {
		t.Fatal(err)
	}
	cfg.TokenMeterMinInput = 60000
	m.cfg.TokenMeterMinInput = cfg.TokenMeterMinInput
	changed := m.tokenMeterRulePolicy(epoch)
	getJob := func(m *Monitor) TokenMeterState {
		t.Helper()
		var j TokenMeterState
		if err := m.storeDB.Where("source_epoch=? AND task=?", epoch, "rules/"+changed.Fingerprint).Take(&j).Error; err != nil {
			t.Fatal(err)
		}
		return j
	}
	if n, err := m.assessTokenMeter(t.Context(), now.Add(time.Minute)); err != nil || n != 32 {
		t.Fatalf("scheduled n=%d err=%v", n, err)
	}
	if j := getJob(m); j.CursorID != 32 || j.Through != 0 || j.WindowTo != 67 {
		t.Fatalf("unbounded cursor %+v", j)
	}
	var assess TokenMeterState
	if err = m.storeDB.Where("source_epoch=? AND task='assess'", epoch).Take(&assess).Error; err != nil || assess.Through != at {
		t.Fatal("old retained results claimed complete", err, assess.Through)
	}
	m.Close()
	m, err = New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if j := getJob(m); j.CursorID != 32 || j.Through != 0 {
		t.Fatal("reopened cursor lost", j)
	}
	tokenMeterDrain(t, m, now.Add(time.Minute))
	check(m, 2, false, 60000)
	if j := getJob(m); j.Through != 1 || j.CursorID != 67 {
		t.Fatal("recalculation did not finish", j)
	}
	if err = m.storeDB.Where("source_epoch=? AND task='assess'", epoch).Take(&assess).Error; err != nil || assess.Through != at+100 {
		t.Fatal("completed coverage not restored", err, assess.Through)
	}
	m.Close()
	m, err = New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if n, err := m.assessTokenMeter(t.Context(), now.Add(2*time.Minute)); err != nil || n != 0 {
		t.Fatalf("same-policy startup recomputed n=%d err=%v", n, err)
	}
	var count int64
	if err = m.storeDB.Model(&TokenMeterFinding{}).Where("source_epoch=? AND log_id=67", epoch).Count(&count).Error; err != nil || count != 2 {
		t.Fatal("same-policy startup appended a duplicate revision", count, err)
	}
	check(m, 2, false, 60000)
	t.Log("settled_observations=67 first_page=32 restarted_cursor=32 final_cursor=67 old_risk=1 new_risk=0 current_contributions=1 revisions=2 same_policy_restart_work=0 old_min_input=20000 frozen_new_min_input=60000")
}

func TestTokenMeterRulePolicyCoverageHTTP(t *testing.T) {
	f := tokenWebFixture(t)
	m := f.m
	epoch := m.cfg.UsageFactsHistorySourceEpoch
	p := m.tokenMeterRulePolicy(epoch)
	if err := m.storeDB.Model(&TokenMeterFinding{}).Where("source_epoch=? AND log_id=1", epoch).Updates(map[string]any{"rule_version": "prior-offline-rule", "evidence_json": gorm.Expr("json_remove(evidence_json,'$.rule_config')")}).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Where("source_epoch=? AND log_id=1", epoch).Delete(&TokenMeterObservation{}).Error; err != nil {
		t.Fatal(err)
	}
	q := gin.H{"source_epoch": epoch, "from": f.at - 1, "to": f.at + 1, "limit": 10, "status": "candidate"}
	read := func() (map[string]any, string) {
		r := tokenWebJSON(t, f.request(t, "detection/query", f.root, "", q, 200))
		status, _ := r["items"].([]any)[0].(map[string]any)["result"].(map[string]any)["assessment_policy_status"].(string)
		return r, status
	}
	r, status := read()
	gaps := fmt.Sprint(r["summary"].(map[string]any)["gaps"])
	if status != "frozen_prior_policy_without_retained_observation" || !strings.Contains(gaps, status) || !strings.Contains(gaps, "rule_policy_recheck_pending") {
		t.Fatalf("initial upgrade=%s gaps=%s", status, gaps)
	}
	if err := m.storeDB.Model(&TokenMeterFinding{}).Where("source_epoch=? AND log_id=1", epoch).Update("rule_version", p.RuleVersion).Error; err != nil {
		t.Fatal(err)
	}
	r, status = read()
	if gaps = fmt.Sprint(r["summary"].(map[string]any)["gaps"]); status != "frozen_policy_unverified_without_retained_observation" || !strings.Contains(gaps, status) || strings.Contains(gaps, "frozen_prior_policy_without_retained_observation") {
		t.Fatalf("unrecorded policy claimed a version: %s %s", status, gaps)
	}
	if err := m.storeDB.Create(&TokenMeterState{SourceEpoch: epoch, Task: "rules/" + p.Fingerprint, Through: 1, CursorID: 4, WindowTo: 4}).Error; err != nil {
		t.Fatal(err)
	}
	var a TokenMeterState
	if err := m.storeDB.Where("source_epoch=? AND task='assess'", epoch).Take(&a).Error; err != nil {
		t.Fatal(err)
	}
	h := tokenWebJSON(t, f.request(t, "detection/health", f.root, "", nil, 200))
	if h["frozen_policy_unverified_without_retained_observation"] != true || h["rule_policy_recheck_pending"] != false || h["state"].(map[string]any)["complete_through"] != float64(a.Through) {
		t.Fatal("expired history pinned retained throughput", h)
	}
	q["from"], q["to"] = f.at+1, f.at+5
	empty := tokenWebJSON(t, f.request(t, "detection/query", f.root, "", q, 200))
	if strings.Contains(fmt.Sprint(empty["summary"].(map[string]any)["gaps"]), "policy") {
		t.Fatal("unrelated window reported a stale policy")
	}
	t.Log("initial_upgrade_visible=true no_observation_old_frozen=true same_version_missing_fingerprint=unverified retained_watermark_unpinned=true unrelated_window_no_false_gap=true")
}
