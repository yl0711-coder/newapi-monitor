package siteusage

import (
	"encoding/json"
	"strings"
	"testing"
)

func fixture(changes map[string]any) []byte {
	v := map[string]any{"schema_version": 1, "record_kind": "usage", "site_id": HongKongSite, "source_log_id": 42, "created_at": 1796639660,
		"event_type": "consume", "user_id": 7, "token_id": 3, "channel_id": 4, "channel_name": "test-channel", "group": "test-group",
		"model": "example", "request_id": "test-request", "quota": 12345, "prompt_tokens": 1024, "completion_tokens": 16, "cache_read_tokens": nil, "cache_write_tokens": 0}
	for k, value := range changes {
		v[k] = value
	}
	b, _ := json.Marshal(v)
	return b
}

func TestRecordPreservesIntegersAndUnknownCache(t *testing.T) {
	r, smoke, err := Decode(HongKongSite, "usage", fixture(nil))
	if err != nil || smoke || r.Quota != 12345 || r.CacheReadTokens != nil || r.CacheWriteTokens == nil || *r.CacheWriteTokens != 0 {
		t.Fatalf("lost source semantics: %+v %v", r, err)
	}
	r, _, err = Decode(HongKongSite, "usage", fixture(map[string]any{"event_type": "refund", "quota": -12345, "channel_name": nil}))
	if err != nil || r.EventType != "refund" || r.Quota != -12345 || r.ChannelName != nil {
		t.Fatal("refund sign/unknown channel changed", err)
	}
}

func TestSiteKeysAndMutableChannelLabels(t *testing.T) {
	hk, _, _ := Decode(HongKongSite, "usage", fixture(nil))
	main, _, err := Decode(MainSite, "usage", fixture(map[string]any{"site_id": MainSite}))
	if err != nil || hk.Key() == main.Key() {
		t.Fatal("cross-site IDs collided")
	}
	if _, _, err := Decode(MainSite, "usage", fixture(nil)); err == nil {
		t.Fatal("source/site binding ignored")
	}
	rename, _, _ := Decode(HongKongSite, "usage", fixture(map[string]any{"channel_name": "renamed"}))
	a, _ := hk.Fingerprint()
	b, _ := rename.Fingerprint()
	if a != b {
		t.Fatal("mutable display label changes economic identity")
	}
	changed, _, _ := Decode(HongKongSite, "usage", fixture(map[string]any{"quota": 12346}))
	b, _ = changed.Fingerprint()
	if a == b {
		t.Fatal("changed quota not detectable")
	}
}

func TestSmokeMarkersAreExcludedButStillBoundToSiteAndSchema(t *testing.T) {
	for _, body := range [][]byte{fixture(map[string]any{"record_kind": "smoke"}), []byte(`{"schema_version":1,"record_kind":"smoke","site_id":"aliyun-hk","created_at":1796639660}`)} {
		r, smoke, err := Decode(HongKongSite, "smoke", body)
		if err != nil || !smoke || r.SourceLogID != 0 {
			t.Fatal("smoke became a billable record", err)
		}
	}
	if _, _, err := Decode(HongKongSite, "usage", fixture(map[string]any{"record_kind": "smoke"})); err == nil {
		t.Fatal("outer/inner kind mismatch accepted")
	}
}

func TestRecordRejectsAmbiguousPrivateMalformedAndUnboundedInput(t *testing.T) {
	for _, change := range []map[string]any{{"schema_version": 2}, {"source_log_id": 0}, {"source_log_id": 1.5}, {"quota": nil}, {"prompt_tokens": -1}, {"cache_read_tokens": -1}, {"quota": "123"}, {"record_kind": "other"}, {"content": "private"}, {"model": strings.Repeat("x", 257)}} {
		if _, _, err := Decode(HongKongSite, "usage", fixture(change)); err == nil {
			t.Fatalf("invalid record accepted: %v", change)
		}
	}
	for _, body := range [][]byte{append(fixture(nil), []byte(` {}`)...), append([]byte(`{"site_id":"main",`), fixture(nil)[1:]...), []byte(`[]`), []byte(strings.Repeat("x", MaxRecordBytes+1))} {
		if _, _, err := Decode(HongKongSite, "usage", body); err == nil {
			t.Fatal("ambiguous/oversized JSON accepted")
		}
	}
}
