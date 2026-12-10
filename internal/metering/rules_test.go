package metering

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func testUsage(input, output int64, extra map[string]any) Snapshot {
	data := map[string]any{"usage_semantic": "anthropic", "request_path": "/v1/messages", "billing_source": "wallet", "group_ratio": 1, "model_ratio": 1, "completion_ratio": 2, "model_price": -1, "cache_tokens": 0, "cache_creation_tokens": 0, "cache_ratio": 0.1}
	for k, v := range extra {
		data[k] = v
	}
	raw, _ := json.Marshal(data)
	return Normalize(json.RawMessage(fmt.Sprint(input)), json.RawMessage(fmt.Sprint(output)), raw)
}
func TestMeteringOperands(t *testing.T) {
	for _, tc := range []struct {
		name         string
		extra        map[string]any
		total, price int64
	}{
		{"anthropic TTL counted once", map[string]any{"cache_tokens": 20, "cache_creation_tokens": 40, "cache_creation_tokens_5m": 10, "cache_creation_tokens_1h": 5, "cache_creation_ratio_5m": 1.5, "cache_creation_ratio_1h": 2, "cache_creation_ratio": 1.25}, 160, 178},
		{"OpenAI input includes cache", map[string]any{"usage_semantic": "openai", "cache_tokens": 80}, 100, 48},
		{"private group disagreement", map[string]any{"user_group_ratio": 0.5}, 100, -1},
		{"subscription distinct", map[string]any{"billing_source": "subscription"}, 100, -1},
		{"separate tool", map[string]any{"tool_surcharges": 1}, 100, -1},
		{"signed diagnostic extension", map[string]any{"kiro_excluded_input_tokens": -1471, "credit_usage": 1.25}, 100, 120},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testUsage(100, 10, tc.extra)
			q, why := Quote(s, nil)
			if s.Total == nil || *s.Total != tc.total || tc.price < 0 && q != nil || tc.price >= 0 && (q == nil || *q != tc.price) {
				t.Fatalf("total=%v quote=%v reason=%s", s.Total, q, why)
			}
		})
	}
	for _, v := range []struct{ raw, state string }{{"", "missing"}, {"null", "null"}, {"0", "valid"}, {"-1", "sentinel"}, {"-2", "invalid"}, {`"9007199254740993"`, "valid"}, {"1.2", "invalid"}} {
		s := Normalize(json.RawMessage(v.raw), nil, nil)
		f := s.field("prompt_tokens")
		if f.State != v.state {
			t.Fatalf("%q => %s", v.raw, f.State)
		}
		if strings.Contains(v.raw, "9007199") && f.Value != "9007199254740993" {
			t.Fatal("big integer precision")
		}
	}
}
func meteringRuleState(t *testing.T, a Assessment, code string) Rule {
	t.Helper()
	for _, r := range a.Rules {
		if r.Code == code {
			return r
		}
	}
	t.Fatal("missing rule", code)
	return Rule{}
}
func TestMeteringReferenceCausalityAndCache(t *testing.T) {
	flag := false
	row := Sample{SourceEpoch: "test", LogID: 1, CreatedAt: 80000, ArrivedAt: 80001, UserID: 1, ChannelID: 10, Model: "m", MappedModel: "r", Group: "g", Path: "/v1/messages", Stream: &flag, Encoding: "identity", ConfigVersion: "one", RequestBytes: ptr(10000), Snapshot: testUsage(1000, 10, nil), Quota: ptr(1020)}
	peers := []Sample{}
	for i := 1; i <= 3; i++ {
		p := row
		p.ChannelID = int64(i)
		p.LogID = int64(i + 1)
		p.Provider = fmt.Sprint(i)
		p.CreatedAt -= 10
		p.ArrivedAt -= 10
		p.Snapshot = testUsage(100, 10, map[string]any{"cache_tokens": 900})
		peers = append(peers, p)
	}
	cfg := RuleConfig{AsOf: 80001}
	a := Evaluate(row, peers, cfg)
	if !a.Risk || a.Reference.CohortGrade != "correlated" || a.Cache == nil || a.Cache.Changed != 3 || a.Cache.Samples[0].WeightedInputPerToken != "19/100" || a.Cache.ReadFraction != "0" || a.LossLowQuota != nil || meteringRuleState(t, a, "input_amplification").Status != "clear" {
		t.Fatal("cache shift or reference grade mismatch")
	}
	row.Snapshot = peers[0].Snapshot
	row.Quota = ptr(210)
	if a = Evaluate(row, peers, cfg); a.Risk || meteringRuleState(t, a, "cache_structure").Status != "clear" {
		t.Fatal("normal cached response marked risky")
	}
	row.Snapshot = testUsage(25000, 10, nil)
	row.Quota = ptr(25020)
	if a = Evaluate(row, peers, cfg); !a.Risk || a.LossLowQuota == nil || *a.LossLowQuota != 24000 || len(a.Reference.Samples) != 3 {
		t.Fatal("amplification not auditable")
	}
	for i := range peers {
		peers[i].Provider = "one"
	}
	a = Evaluate(row, peers, cfg)
	if a.Reference.CohortGrade != "inferred" || a.LossLowQuota != nil {
		t.Fatal("single provider treated as independent")
	}
	peers[0].Excluded = true
	peers[1].ArrivedAt = 80040
	peers[2].CreatedAt = 80020
	if a = Evaluate(row, peers, cfg); a.Reference.Count != 0 {
		t.Fatal("future or suspect reference leaked")
	}
	cfg.AsOf = 80040
	cfg.ForwardSeconds = 300
	if a = Evaluate(row, peers, cfg); a.Reference.Count != 2 {
		t.Fatal("late reference not visible")
	}
	for i := range peers {
		peers[i].Excluded = false
		peers[i].CreatedAt -= 7200
		peers[i].ArrivedAt = peers[i].CreatedAt
	}
	cfg.MinHistorical = 3
	a = Evaluate(row, peers, cfg)
	if a.Reference.Kind != "historical" || a.Reference.Count != 3 {
		t.Fatal("historical fallback missing")
	}
	cfg.ClusterHits = 3
	cfg.PriorReference = &a.Reference
	peers[0].Snapshot = testUsage(10000, 10, nil)
	a = Evaluate(row, peers, cfg)
	if !a.Reference.Frozen || *a.Reference.High != 1000 {
		t.Fatal("historical reference moved during incident")
	}
	for i := range peers {
		peers[i].CreatedAt = row.CreatedAt - 1
		peers[i].ArrivedAt = row.CreatedAt - 1
	}
	cfg.ClusterHits = 0
	a = Evaluate(row, peers, cfg)
	if a.Reference.Kind != "contemporary" {
		t.Fatal("missing initial contemporary version")
	}
	cfg.ClusterHits = 3
	cfg.PriorReference = &a.Reference
	version := a.Reference.Version
	peers[0].Snapshot = testUsage(100000, 10, nil)
	a = Evaluate(row, peers, cfg)
	if !a.Reference.Frozen || a.Reference.Version != version || *a.Reference.High != 10000 {
		t.Fatal("incident changed previously observed contemporary bound")
	}
	cfg.PriorReference = nil
	a = Evaluate(row, peers, cfg)
	if !a.Reference.Frozen || a.Reference.Count != 0 || a.LossLowQuota != nil {
		t.Fatal("suspect observations formed new baseline")
	}
}
func TestMeteringSSEFieldOverlay(t *testing.T) {
	start := "event: message_start\r\ndata: {\"type\":\"message_start\",\r\ndata: \"message\":{\"usage\":{\"input_tokens\":100,\"cache_read_input_tokens\":10,\"cache_creation_input_tokens\":2}}}\r\n\r\n"
	ping := "data: {\"type\":\"ping\"}\r\n\r\n"
	delta := "data: {\"type\":\"message_delta\",\"usage\":{\"input_tokens\":200}}\r\n\r\n"
	output := "data: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":5,\"kiro_excluded_input_tokens\":-1471}}\r\n\r\n"
	stop := "data: {\"type\":\"message_stop\"}\r\n\r\n"
	ok := ReadAnthropicSSE(strings.NewReader(start + ping + delta + output + stop))
	if ok.Error != "" || *ok.Start.Total != 112 || *ok.Final.Total != 212 || ok.Deltas != 2 || ok.Final.Fields["output_tokens"].Value != "5" || ok.Final.Fields["kiro_excluded_input_tokens"].Value != "-1471" {
		t.Fatal("SSE field overlay failed")
	}
	for _, in := range []string{start, delta + stop, start + "data: {broken}\n\n" + stop, start + strings.TrimSpace(stop)} {
		res := ReadAnthropicSSE(strings.NewReader(in))
		if res.Error == "" || res.Final != nil {
			t.Fatal("broken stream promoted to final")
		}
	}
}
