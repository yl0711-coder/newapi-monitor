package monitor

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"

	"github.com/yl0711-coder/newapi-monitor/internal/metering"
)

func TestTokenMeteringCrossTier(t *testing.T) {
	expr := `len <= 1000 ? tier("small",p*2+c*2) : tier("large",p*10+c*2)`
	fields := map[string]any{"billing_mode": "tiered_expr", "billing_source": "wallet", "group_ratio": 1, "usage_semantic": "anthropic", "cache_tokens": 0, "cache_creation_tokens": 0, "request_path": "/v1/messages", "quota_per_unit": 500000, "matched_tier": "large", "expr_b64": base64.StdEncoding.EncodeToString([]byte(expr))}
	raw, _ := json.Marshal(fields)
	s := normalizeTokenMeterSnapshot(json.RawMessage("2000"), json.RawMessage("10"), raw)
	actual, why := metering.Quote(s, nil)
	if actual == nil || *actual != 10010 {
		t.Fatal("actual recorded charge", why)
	}
	n := int64(500)
	expected, why := metering.Quote(s, &n)
	if expected == nil || *expected != 510 {
		t.Fatal("counterfactual did not reselect tier", why)
	}
	safe, _ := json.Marshal(s)
	if strings.Contains(string(safe), "expr_b64") || strings.Contains(string(safe), "small") {
		t.Fatal("expression or branch label persisted")
	}
	s.QuotaPerUnit = nil
	if q, _ := metering.Quote(s, &n); q != nil {
		t.Fatal("missing unit silently substituted")
	}
	fields["usage_semantic"] = "openai"
	fields["request_path"] = "/v1/responses"
	fields["cache_tokens"] = 200
	delete(fields, "cache_creation_tokens")
	raw, _ = json.Marshal(fields)
	s = normalizeTokenMeterSnapshot(json.RawMessage("2000"), json.RawMessage("10"), raw)
	if q, why := metering.Quote(s, nil); q == nil || *q != 10010 {
		t.Fatal("OpenAI inclusive input tier", why)
	}
	fields["cache_creation_tokens"] = nil
	raw, _ = json.Marshal(fields)
	s = normalizeTokenMeterSnapshot(json.RawMessage("2000"), json.RawMessage("10"), raw)
	if q, _ := metering.Quote(s, nil); q != nil {
		t.Fatal("unknown write promoted to known")
	}
}
