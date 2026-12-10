package monitor

import (
	"fmt"
	"maps"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func TestTokenMeterPaginationAfterSourceRepair(t *testing.T) {
	for _, scope := range []string{"other-channel", "other-group", "matching"} {
		t.Run(scope, func(t *testing.T) {
			m := tokenMeterTestMonitor(t)
			now := time.Now()
			// Keep both simulated assessment rounds in the past so that the
			// real HTTP clock sees the same scheduled-recheck status.
			at := now.Unix()/300*300 - 7200
			for id := int64(1); id <= 3; id++ {
				channel := int64(7)
				if scope == "other-channel" && id == 3 {
					channel = 8
				}
				tokenMeterAddTestLog(t, m, id, at+id*20, channel, 100, 600000, fmt.Sprint("cursor-fixture-", id))
			}
			if _, err := m.prodDB.Exec("UPDATE logs SET `group`=CASE id WHEN 1 THEN NULL WHEN 2 THEN '' ELSE 'other' END"); err != nil {
				t.Fatal(err)
			}
			read := func(task string, instant int64) {
				t.Helper()
				if _, err := m.scanTokenMeterPage(t.Context(), task, time.Unix(instant, 0), 32); err != nil {
					t.Fatal(err)
				}
			}
			read("ingest", at+900)
			tokenMeterDrain(t, m, time.Unix(at+900, 0))
			m.cfg.SessionSecret = strings.Repeat("fixture-", 6)
			f := &tokenMeterWebFixture{m: m, r: gin.New(), root: m.signSession("local", roleRoot, now.Unix())}
			m.RegisterRoutes(f.r)
			q := gin.H{"source_epoch": "source-test", "from": at, "to": at + 300, "status": "candidate", "channel_id": 7, "limit": 1}
			if scope != "other-channel" {
				q["group_set"], q["group"] = true, ""
			}
			report := func(query gin.H) map[string]any {
				t.Helper()
				return tokenWebJSON(t, f.request(t, "detection/query", f.root, "", query, 200))
			}
			first := report(q)
			if first["has_more"] != true {
				t.Fatal("expected a second page")
			}
			head := tokenObj(tokenObj(first["items"].([]any)[0])["request"])
			next := maps.Clone(q)
			next["after_at"], next["after_id"], next["snapshot"] = head["created_at"], head["log_id"], first["snapshot"]
			expected := report(next)
			id := 3
			if scope == "matching" {
				id = 2
			}
			if _, err := m.prodDB.Exec("UPDATE logs SET quota=quota+13 WHERE id=?", id); err != nil {
				t.Fatal(err)
			}
			read("repair", at+3600)
			through := func(r map[string]any) float64 { return tokenObj(r["latest_progress"])["detected_through"].(float64) }
			fresh := report(q)
			if through(fresh) >= through(first) {
				t.Fatal("the report did not expose the coverage rollback while reassessment was pending")
			}
			if scope == "matching" {
				f.request(t, "detection/query", f.root, "", next, 409)
			} else if after := report(next); after["snapshot"] != expected["snapshot"] || !reflect.DeepEqual(after["items"], expected["items"]) || after["has_more"] != expected["has_more"] {
				t.Fatal("unrelated source repair changed the second page")
			}
			tokenMeterDrain(t, m, time.Unix(at+3601, 0))
			if scope == "matching" {
				f.request(t, "detection/query", f.root, "", next, 409)
			} else {
				after := report(next)
				same := reflect.DeepEqual(after["items"], expected["items"]) && after["has_more"] == expected["has_more"] && after["snapshot"] == expected["snapshot"]
				t.Logf("HTTP 200, identical second page before and after reassessment=%t, detected_through=%.0f→%.0f→%.0f", same, through(first), through(fresh), through(after))
				if !same || through(after) != through(first) {
					t.Fatal("reassessment did not restore coverage with the original second page")
				}
			}
		})
	}
}

func TestTokenMeterEventScopeWithSameMembers(t *testing.T) {
	f := tokenWebFixture(t)
	db := f.m.storeDB
	event := TokenMeterEvent{SourceEpoch: "fixture", EventKey: "cursor-test", ChannelID: 8, Model: "model-a"}
	if err := db.Create(&event).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&TokenMeterFinding{}).Where("source_epoch=? AND log_id=1 AND current=1", event.SourceEpoch).Update("event_key", event.EventKey).Error; err != nil {
		t.Fatal(err)
	}
	q := gin.H{"source_epoch": event.SourceEpoch, "from": f.at - 1, "to": f.at + 1, "event_key": event.EventKey, "limit": 1}
	first := tokenWebJSON(t, f.request(t, "detection/query", f.root, "", q, 200))
	q["after_id"], q["after_at"], q["snapshot"] = 1, f.at, first["snapshot"]
	before := tokenWebJSON(t, f.request(t, "detection/query", f.root, "", q, 200))
	// Row 1 is directly tagged; the channel scope adds only row 2.
	if err := db.Model(&event).Update("single_log_id", 2).Error; err != nil {
		t.Fatal(err)
	}
	after := tokenWebJSON(t, f.request(t, "detection/query", f.root, "", q, 200))
	if after["snapshot"] != before["snapshot"] || !reflect.DeepEqual(after["items"], before["items"]) {
		t.Fatal("event expansion retained the same members but changed the page")
	}
	if err := db.Model(&event).Update("single_log_id", 1).Error; err != nil {
		t.Fatal(err)
	}
	f.request(t, "detection/query", f.root, "", q, 409)
}
