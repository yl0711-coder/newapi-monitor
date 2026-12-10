package monitor

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
	"time"
)

func TestTokenMeterEntryLimitPerRequest(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	enableTestNginxEvidence(t, m)
	m.cfg.NginxEvidenceMode = "verified"
	at := time.Now().Unix()/60*60 - 120
	now := time.Unix(at+120, 0)
	for id, name := range []string{"single", "busy"} {
		tokenMeterAddTestLog(t, m, int64(id+1), at, 7, 100, 120, name)
	}
	if _, err := m.scanTokenMeterPage(t.Context(), "live", now, 500); err != nil {
		t.Fatal(err)
	}
	put := func(name, ref string) {
		tokenMeterPutEdge(t, m, name, ref, at, 8000, m.cfg.NginxEvidenceHMACKeyID, m.cfg.NginxEvidenceHMACKey, "identity")
	}
	put("single", "only")
	for i := range 256 {
		put("busy", fmt.Sprint("busy-", i))
	}
	var obs []TokenMeterObservation
	if err := m.storeDB.Order("log_id").Find(&obs).Error; err != nil || len(obs) != 2 {
		t.Fatal("observations", err, len(obs))
	}
	get := func(rows []TokenMeterObservation) map[int64]tokenMeterEntry {
		hits, err := m.tokenMeterEntries(t.Context(), rows, now.Unix())
		if err != nil {
			t.Fatal(err)
		}
		return hits
	}
	a, b := get(obs[:1])[1], get(obs[1:])[2]
	if a.Status != "linked" || !reflect.DeepEqual(a.Refs, []string{tokenMeterProjectionHash("only")}) || b.Status != "conflict" || len(b.Refs) != 4 {
		t.Fatal("single-request controls", a.Status, b.Status)
	}
	for _, batch := range [][]TokenMeterObservation{obs, {obs[1], obs[0]}} {
		hits := get(batch)
		if !reflect.DeepEqual(hits[1], a) || !reflect.DeepEqual(hits[2], b) {
			t.Fatal("mixed lookup differed from separate queries")
		}
	}
	tokenMeterDrain(t, m, now)
	f := &tokenMeterWebFixture{m: m}
	if err := m.storeDB.Order("log_id").Find(&obs).Error; err != nil {
		t.Fatal(err)
	}
	put("busy", "over-cap")
	overflow := get(obs)
	if !reflect.DeepEqual(overflow[1], a) || overflow[2].Status != "conflict" || !overflow[2].ReadTruncated || !reflect.DeepEqual(overflow[2].Refs, b.Refs) {
		t.Fatal("overflow leaked to another request")
	}
	// A journal-triggered assessment persists the reread before the edge
	// store shrinks. Keep the separately owned edge DB for the new Monitor.
	if err := m.storeDB.Model(&TokenMeterObservation{}).Where("log_id=2").Update("next_check_at", 1).Error; err != nil {
		t.Fatal(err)
	}
	tokenMeterDrain(t, m, now)
	edgeDB := m.nginxEvidenceDB
	reopenTokenMeterHTTPFixture(t, f)
	m = f.m
	m.nginxEvidenceDB = edgeDB
	for i, want := range []tokenMeterEntry{a, overflow[2]} {
		var saved TokenMeterObservation
		var entry tokenMeterEntry
		if err := f.m.storeDB.Where("log_id=?", i+1).Take(&saved).Error; err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal([]byte(saved.EdgeJSON), &entry); err != nil || saved.LinkStatus != want.Status || !reflect.DeepEqual(entry, want) {
			t.Fatal("persisted entry mismatch", i, err)
		}
	}
	narrow := edgeDB.Where("oneapi_id_hmac=? AND event_id<>?", obs[1].RequestHMAC, tokenMeterProjectionHash("over-cap")).Delete(&NginxRequestEvidence{})
	if narrow.Error != nil || narrow.RowsAffected != 256 {
		t.Fatal("expected to remove 256 of 257 source events", narrow.RowsAffected, narrow.Error)
	}
	// The retry scheduled by the truncated read sees just one remaining
	// event. Only the current read's truncation flag should clear.
	tokenMeterDrain(t, m, now.Add(61*time.Second))
	reopenTokenMeterHTTPFixture(t, f)
	var saved TokenMeterObservation
	var latest tokenMeterEntry
	if err := f.m.storeDB.Where("log_id=2").Take(&saved).Error; err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(saved.EdgeJSON), &latest); err != nil || latest.Status != "conflict" || saved.LinkStatus != "conflict" || latest.ReadTruncated || !reflect.DeepEqual(latest.Refs, b.Refs) || saved.EdgeBytes != nil {
		t.Fatal("partial source restore downgraded a confirmed conflict", latest, err)
	}
	t.Log("A=1 linked/1 B=256 conflict/4; B=257 conflict/4 read_truncated=true, unchanged A; main SQLite restart then source=1 and second restart: conflict/4 read_truncated=false")
}
