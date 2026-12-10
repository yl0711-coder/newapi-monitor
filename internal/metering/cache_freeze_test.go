package metering

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestReferencePricingOperands(t *testing.T) {
	base := testUsage(100, 10, nil)
	if base.ReferencePriceKey() != testUsage(1000, 20, map[string]any{"cache_ratio": "0.10"}).ReferencePriceKey() {
		t.Fatal("equal rates have different keys depending on their spelling or usage")
	}
	for _, k := range []string{"cache_ratio", "model_ratio", "completion_ratio", "cache_creation_ratio", "cache_creation_ratio_5m", "cache_creation_ratio_1h", "group_ratio", "user_group_ratio", "model_price"} {
		if base.ReferencePriceKey() == testUsage(100, 10, map[string]any{k: 3}).ReferencePriceKey() {
			t.Fatal("different rate shares a reference key", k)
		}
	}
}

func TestFrozenCacheThreeStates(t *testing.T) {
	stream := true
	candidate := Sample{SourceEpoch: "local", LogID: 1, UserID: 1, ChannelID: 10, CreatedAt: 100, ArrivedAt: 105, Model: "m", Group: "g", Path: "/v1/messages", MappedModel: "r", ConfigVersion: "one", Encoding: "identity", Stream: &stream, RequestBytes: ptr(5000), Snapshot: testUsage(1000, 10, nil), Quota: ptr(1020)}
	for _, tt := range []struct {
		name        string
		fresh, read int64
		count       int
		state       string
	}{{"hit", 100, 900, 3, "hit"}, {"clear", 1000, 0, 3, "clear"}, {"unavailable", 100, 900, 2, "unavailable"}} {
		t.Run(tt.name, func(t *testing.T) {
			var peers []Sample
			for i := 0; i < tt.count; i++ {
				p := candidate
				p.ArrivedAt = 99
				p.CreatedAt = 98
				p.LogID = int64(20 + i)
				p.ChannelID = int64(i + 1)
				p.Snapshot = testUsage(tt.fresh, 10, map[string]any{"cache_tokens": tt.read})
				peers = append(peers, p)
			}
			cfg := RuleConfig{AsOf: 105}
			first := Evaluate(candidate, peers, cfg)
			if meteringRuleState(t, first, "cache_structure").Status != tt.state {
				t.Fatal("unexpected initial cache rule")
			}
			raw, e := json.Marshal(first.Reference)
			if e != nil {
				t.Fatal(e)
			}
			var stored Reference
			if e = json.Unmarshal(raw, &stored); e != nil {
				t.Fatal(e)
			}
			cfg.ClusterHits = 3
			cfg.PriorReference = &stored
			frozen := Evaluate(candidate, nil, cfg)
			if !frozen.Reference.Frozen || frozen.Risk != first.Risk || meteringRuleState(t, frozen, "cache_structure").Status != tt.state || !reflect.DeepEqual(frozen.Cache, first.Cache) {
				t.Fatal("frozen cache classification or fractions changed")
			}
			for i := range stored.Samples {
				stored.Samples[i].Cache = nil
			}
			old := Evaluate(candidate, peers, cfg)
			if old.Risk || meteringRuleState(t, old, "cache_structure").Status != "unavailable" {
				t.Fatal("legacy missing cache fields were inferred from today's peers")
			}
		})
	}
}
