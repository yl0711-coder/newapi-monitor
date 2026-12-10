package monitor

import (
	"testing"
	"time"
)

func TestTokenMeterTaskHealthAfterRecovery(t *testing.T) {
	f := tokenWebFixture(t)
	now := time.Now().Unix()
	for _, s := range []TokenMeterState{
		{Task: "live", SourceEpoch: "fixture", Through: now - 60, LastSuccess: now - 3, LastFailure: now - 3, Error: "source_receive_timeout"},
		{Task: "repair", SourceEpoch: "fixture", Through: now - 3500, CoverageFrom: now - 3800, WindowFrom: now - 3500, WindowTo: now - 3200,
			CursorAt: now - 3470, CursorID: 250, RepairSweepTo: now - 600, LastSuccess: now - 1, LastFailure: now - 10, LastFailureReason: "source_wait_timeout"},
	} {
		if err := f.m.storeDB.Create(&s).Error; err != nil {
			t.Fatal(err)
		}
	}
	get := func() (map[string]any, map[string]map[string]any) {
		h := tokenWebJSON(t, f.request(t, "health", f.root, "", nil, 200))
		lanes := map[string]map[string]any{}
		for _, raw := range h["tasks"].([]any) {
			lane := raw.(map[string]any)
			lanes[lane["task"].(string)] = lane
		}
		return h, lanes
	}
	h, tasks := get()
	if h["failed_windows"] != float64(1) || tasks["live"]["status"] != "failed" || tasks["live"]["last_failure_reason"] != "source_receive_timeout" ||
		tasks["repair"]["status"] != "success" || tasks["repair"]["last_failure_reason"] != "source_wait_timeout" || tasks["ingest"]["status"] != "success" {
		t.Fatalf("one failed reader with healthy closure and recovered repair: %v", tasks)
	}
	if tasks["repair"]["cursor_at"] != float64(now-3470) || tasks["repair"]["sweep_complete_through"] != float64(now-3500) ||
		tasks["repair"]["sweep_to"] != float64(now-600) {
		t.Fatal("repair must distinguish partial-page progress, finished windows and its pending end", tasks["repair"])
	}
	f.m.recordTokenMeterTiming("repair", tokenMeterTaskTiming{Failure: "local_claim"})
	h, tasks = get()
	if h["failed_windows"] != float64(2) || tasks["repair"]["last_failure_reason"] != "local_claim" || tasks["repair"]["through"] != float64(now-3500) {
		t.Fatal("a failure before claiming the cursor must be visible with the last durable position")
	}
	result := tokenWebJSON(t, f.request(t, "detection/health", f.root, "", nil, 200))
	if result["awaiting_first_assessment"] != float64(1) || result["awaiting_reassessment"] != float64(0) {
		t.Fatal("unassessed and queued reassessments must be separate", result)
	}
}

func TestTokenMeterEntryAvailability(t *testing.T) {
	for _, tc := range []struct{ mode, reason string }{{"off", "source_off"}, {"verified", "entry_store_unavailable"}} {
		m := &Monitor{cfg: Settings{NginxEvidenceMode: tc.mode}}
		hit, err := m.tokenMeterEntries(t.Context(), []TokenMeterObservation{{LogID: 1}}, 1)
		if err != nil || hit[1].Status != tc.reason || m.tokenMeterEntrySourceReason(tc.mode) != tc.reason {
			t.Fatal(tc.mode, hit[1].Status, err)
		}
	}
}
