package monitor

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestAlertCenterTestMailBoundary(t *testing.T) {
	m := newTestMonitor(t)
	m.cfg.AlertCenter = AlertCenterSettings{
		Environment:    "acceptance-8204",
		Enabled:        true,
		Evaluate:       true,
		Notify:         false,
		TestNotify:     true,
		TestRecipients: "test@example.invalid",
	}
	m.cfg.AlertsDisabled = true
	cfg := defaultAlertConfig()
	cfg.Enabled, cfg.SMTPHost, cfg.SMTPPort = true, "smtp.invalid", 465
	rvCheck(t, m.saveAlertConfig(cfg))
	z := acZoneDefault("troubleshoot")
	z.Enabled = true
	z.Mail = acMailSettings{Enabled: true, Recipients: []string{"test@example.invalid"}}
	got, reason := m.acMailGateMode(m.storeDB, "troubleshoot", z, true)
	if reason != "" || got.Recipients != "test@example.invalid" {
		t.Fatalf("acceptance test mail gate rejected: reason=%q recipients=%q", reason, got.Recipients)
	}
	if m.acNotifyAllowed() {
		t.Fatal("test mail gate must not enable normal alert delivery")
	}
	if _, reason = m.acMailGate(m.storeDB, "troubleshoot", z); reason != "环境通知未启用" {
		t.Fatalf("normal alert gate changed: reason=%q", reason)
	}

	m.cfg.AlertCenter.Environment = "production"
	if _, reason = m.acMailGateMode(m.storeDB, "troubleshoot", z, true); reason != "环境测试邮件未授权" {
		t.Fatalf("non-acceptance test mail was not rejected: reason=%q", reason)
	}
	m.cfg.AlertCenter.Environment = "acceptance-8204"
	m.cfg.AlertCenter.TestRecipients = "other@example.invalid"
	if _, reason = m.acMailGateMode(m.storeDB, "troubleshoot", z, true); reason != "环境测试邮件收件人未授权" {
		t.Fatalf("recipient allowlist was not enforced: reason=%q", reason)
	}
}

func TestAlertCenterZoneTestUsesAcceptanceOnlyGate(t *testing.T) {
	m := newTestMonitor(t)
	m.cfg.SessionSecret = randomSecret()
	m.cfg.AlertCenter = AlertCenterSettings{
		Environment:    "acceptance-8204",
		Enabled:        true,
		Evaluate:       true,
		Notify:         false,
		TestNotify:     true,
		TestRecipients: "test@example.invalid",
	}
	m.cfg.AlertsDisabled = true
	cfg := defaultAlertConfig()
	cfg.Enabled, cfg.SMTPHost, cfg.SMTPPort = true, "smtp.invalid", 465
	rvCheck(t, m.saveAlertConfig(cfg))
	z := acZoneDefault("troubleshoot")
	z.Enabled = true
	z.Mail = acMailSettings{Enabled: true, Recipients: []string{"test@example.invalid"}}
	rvCheck(t, m.acStoreZone(m.storeDB, "troubleshoot", "tester", z, 1))

	var sent int
	m.acSender = func(_ context.Context, _ AlertConfig, _, _, _ string) error {
		sent++
		return nil
	}
	r := gin.New()
	m.registerAlertCenterRoutes(r)
	wbCall(t, m, r, "/alert-center/zones/troubleshoot/test", map[string]any{"version": 1}, nil, 200)
	if sent != 1 {
		t.Fatalf("acceptance test mail sender calls=%d", sent)
	}

	m.cfg.AlertCenter.TestNotify = false
	w := wbRequest(m, r, "/alert-center/zones/troubleshoot/test", map[string]any{"version": 1}, "support", roleRoot)
	if w.Code != 200 || strings.Contains(w.Body.String(), `"state":"accepted"`) {
		t.Fatalf("disabled test mail path: status=%d body=%s", w.Code, w.Body.String())
	}
	var body struct {
		State  string `json:"state"`
		Reason string `json:"reason"`
	}
	if json.Unmarshal(w.Body.Bytes(), &body) != nil || body.State != "restricted" || body.Reason != "环境测试邮件未授权" {
		t.Fatalf("missing explicit restriction: %s", w.Body.String())
	}
}
