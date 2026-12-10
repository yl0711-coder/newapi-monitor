package monitor

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func TestLogChainDeferredListResolvesPolicyHostFromEndErrorAttempt(t *testing.T) {
	const domain, host, provider = "example.com", "api.example.com", "policy-provider"
	const raw = `{"stream_status":{"end_error":"{\"attempt_id\":\"target\"}"},"admin_info":{"request_policy":[
		{"attempt":1,"channel_id":7,"attempt_id":"target","actual_upstream_host":"api.example.com","provider_request_id":"policy-provider"},
		{"attempt":2,"channel_id":9,"attempt_id":"retry","actual_upstream_host":"other.example.net","provider_request_id":"sibling-provider"}]}}`
	at := time.Date(2026, 9, 8, 12, 0, 0, 0, cstLocation).Unix()
	m := newLogChainExecMonitor(t, []logChainSeedRow{
		{ID: 1, Type: 5, UserID: 7, ChannelID: 7, RequestID: "source-root", CreatedAt: at, Content: "status_code=400, request body rejected", Other: raw},
	})
	m.cfg.UpstreamErrorLogSyncEnabled = true
	enableCorrelateCoverage(t, m, domain, at-60, at+60)
	upstream := upRow(domain, 91, provider, "future-model", 400, at)
	upstream.Content = "future-model requires adaptive thinking"
	if err := m.storeDB.Create(&upstream).Error; err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	scope := logChainScope{FromTs: at - 60, ToTs: at + 60, Limit: 5, Anomaly: anomalyErrAnom}
	direct, more, err := m.queryLogChain(ctx, scope, nil)
	if err != nil || len(direct) != 1 || more {
		t.Fatalf("direct source read: rows=%d more=%t error=%v", len(direct), more, err)
	}
	if err := m.attachChannelSnaps(ctx, direct); err != nil {
		t.Fatal(err)
	}
	if err := m.attachLogChainUpstreamMatches(ctx, direct); err != nil {
		t.Fatal(err)
	}
	logChainRefreshFaults(direct)
	assertVerdict := func(path string, row LogChainRow) {
		t.Helper()
		if !row.ChannelUnresolved || row.DiagnosticFacts.value("attempt_id") != "target" ||
			row.DiagnosticFacts.value("actual_upstream_host") != host || logChainDiagnosticJoinKey(row) != provider {
			t.Fatalf("%s source row lost the host or provider of the selected attempt", path)
		}
		if row.UpstreamMatch == nil || row.UpstreamMatch.Confidence != correlateExact || row.UpstreamMatch.JoinKey != provider {
			t.Fatalf("%s selected provider and its recorded host must match even without a channel snapshot", path)
		}
		if row.Diagnosis == nil || row.FaultEvidence == nil {
			t.Fatalf("%s fault=%q diagnosis_present=%t evidence_present=%t", path, row.Fault, row.Diagnosis != nil, row.FaultEvidence != nil)
		}
		if row.Diagnosis.RuleID != "LC-030" || !row.Diagnosis.CauseKnown || row.Fault != faultDownstream ||
			row.FaultEvidence.Responsibility != RespClient || row.FaultEvidence.GovernanceEligible {
			t.Fatalf("%s fault=%q rule=%q causeKnown=%t resp=%q variant=%q eligible=%t", path, row.Fault, row.Diagnosis.RuleID,
				row.Diagnosis.CauseKnown, row.FaultEvidence.Responsibility, row.FaultEvidence.Variant, row.FaultEvidence.GovernanceEligible)
		}
	}
	assertVerdict("direct", direct[0])

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodGet, "/logchain/requests?from=2026-09-08&to=2026-09-08&anomaly=err_anom", nil)
	m.serveLogChainRequests(c)
	var page struct {
		Rows    []LogChainRow
		HasMore bool `json:"has_more"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil || w.Code != http.StatusOK || len(page.Rows) != 1 || page.HasMore {
		t.Fatalf("HTTP %d rows=%d more=%t error=%v", w.Code, len(page.Rows), page.HasMore, err)
	}
	assertVerdict("HTTP", page.Rows[0])
	if page.Rows[0].ID != direct[0].ID || page.Rows[0].Diagnosis.RuleID != direct[0].Diagnosis.RuleID ||
		page.Rows[0].FaultReason != direct[0].FaultReason {
		t.Fatal("list and direct read returned different conclusions for the same source input")
	}
}
