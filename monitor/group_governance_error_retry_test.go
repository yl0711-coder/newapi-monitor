package monitor

import (
	"errors"
	"testing"
)

func ggInsertRetryTestDelivery(t *testing.T, m *Monitor, at, id int64, group, model string) {
	t.Helper()
	const raw = `{"request_path":"/v1/responses","attempt_id":"try-1","error_source":"upstream","failure_stage":"await_response_headers","transport_error":"upstream_timeout","stream_status":{"error_count":1,"response_status":"failed"}}`
	if _, err := m.prodDB.Exec("INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,`group`,request_id,other,prompt_tokens,completion_tokens,quota,is_stream) VALUES(?,?,1,?,2,?,?,'fixture-root',?,1,0,50,1)", id, id, at, model, group, raw); err != nil {
		t.Fatal(err)
	}
}

func ggReadRetryTestMinute(t *testing.T, m *Monitor, at int64) GroupGovernanceErrorMinute {
	t.Helper()
	var row GroupGovernanceErrorMinute
	if err := m.storeDB.Where("bucket_ts=? AND channel_id=1 AND grp='g' AND model='m'", at).First(&row).Error; err != nil {
		t.Fatal(err)
	}
	return row
}

func TestGGErrorMinuteRetryAfterSourceRecovery(t *testing.T) {
	m := ggPublicationFixture(t)
	db, counts := newCountingFakeProdDB(t)
	m.prodDB = db
	now := modelFRTTestNow
	at := customerHealthSourceFinalizedThrough(now) - 60
	if err := m.storeDB.Model(&CapacityUserMinuteSample{}).Where("bucket_ts=?", at).Update("anomaly", 1).Error; err != nil {
		t.Fatal(err)
	}
	old := GroupGovernanceErrorMinute{BucketTs: at, ChannelID: 1, Grp: "g", Model: "m", Anomaly: 1, AnomalyRead: 1, Version: 7, ReasonsJSON: "null", CapturedAt: at}
	if err := m.storeDB.Create(&old).Error; err != nil {
		t.Fatal(err)
	}
	ggInsertRetryTestDelivery(t, m, at, 1, "g", "m")
	if _, err := db.Exec("ALTER TABLE logs RENAME TO unavailable_logs"); err != nil {
		t.Fatal(err)
	}
	check := func(turn int64, wantRead int64) {
		t.Helper()
		if err := m.rebuildGroupGovernanceErrorMinute(t.Context(), now.Unix()+turn); err != nil {
			t.Fatal(err)
		}
		row := ggReadRetryTestMinute(t, m, at)
		if row.Version != groupGovernanceErrorVersion || row.CapturedAt != now.Unix()+turn || row.Anomaly != 1 || row.AnomalyRead != wantRead || counts.logs.Load() != turn+1 {
			t.Fatalf("turn %d: version=%d captured=%d read=%d/%d source reads=%d", turn, row.Version, row.CapturedAt, row.AnomalyRead, row.Anomaly, counts.logs.Load())
		}
		report, err := m.readGroupGovernanceMetrics(t.Context(), now)
		if err != nil || len(report.Metrics) != 1 {
			t.Fatal(report.Metrics, err)
		}
		metric := report.Metrics[0]
		if metric.ErrorsComplete != (wantRead == 1) || int64(len(metric.Reasons)) != wantRead || (wantRead == 0 && (metric.Errors != 0 || metric.Pending != 1)) {
			t.Fatalf("turn %d: complete=%v pending=%d errors=%d reasons=%v", turn, metric.ErrorsComplete, metric.Pending, metric.Errors, metric.Reasons)
		}
		t.Logf("turn=%d version=%d anomaly_read=%d/%d errors_complete=%v source_reads=%d", turn+1, row.Version, row.AnomalyRead, row.Anomaly, metric.ErrorsComplete, counts.logs.Load())
	}
	check(0, 0)
	if _, err := db.Exec("ALTER TABLE unavailable_logs RENAME TO logs"); err != nil {
		t.Fatal(err)
	}
	check(1, 1)
	if err := m.rebuildGroupGovernanceErrorMinute(t.Context(), now.Unix()+2); err != nil || counts.logs.Load() != 2 {
		t.Fatalf("complete minute was revisited: source reads=%d err=%v", counts.logs.Load(), err)
	}
}

func TestGGErrorMinuteRetryRotatesPastPersistentFailure(t *testing.T) {
	m := ggPublicationFixture(t)
	m.prodDB = newFakeProdDB(t)
	now := modelFRTTestNow.Unix()
	latest := customerHealthSourceFinalizedThrough(modelFRTTestNow) - 60
	older := latest - 60
	// This minute can never publish: its type=5 source population is missing.
	if err := m.storeDB.Model(&CapacityUserMinuteSample{}).Where("bucket_ts=?", latest).Update("failed", 1).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&CapacityUserMinuteSample{BucketTs: older, UserID: 1, ChannelID: 1, Grp: "g", ModelName: "m", Anomaly: 1}).Error; err != nil {
		t.Fatal(err)
	}
	ggInsertRetryTestDelivery(t, m, older, 1, "g", "m")
	ctx := t.Context()
	if err := m.rebuildGroupGovernanceErrorMinute(ctx, now); !errors.Is(err, errCustomerHealthClassificationChanged) {
		t.Fatalf("first turn must see the latest minute's missing source: %v", err)
	}
	var published int64
	if err := m.storeDB.Model(&GroupGovernanceErrorMinute{}).Count(&published).Error; err != nil || published != 0 {
		t.Fatalf("first turn also repaired the older minute: published=%d err=%v", published, err)
	}
	if err := m.rebuildGroupGovernanceErrorMinute(ctx, now+1); err != nil {
		t.Fatal(err)
	}
	row := ggReadRetryTestMinute(t, m, older)
	if row.Version != groupGovernanceErrorVersion || row.Anomaly != 1 || row.AnomalyRead != 1 || row.CapturedAt != now+1 {
		t.Fatalf("older minute did not progress on second turn: %+v", row)
	}
	if err := m.rebuildGroupGovernanceErrorMinute(ctx, now+2); !errors.Is(err, errCustomerHealthClassificationChanged) {
		t.Fatalf("third turn must retry the latest minute: %v", err)
	}
	if err := m.storeDB.Model(&GroupGovernanceErrorMinute{}).Count(&published).Error; err != nil || published != 1 || ggReadRetryTestMinute(t, m, older).CapturedAt != now+1 {
		t.Fatalf("failure replaced the repaired projection: published=%d err=%v", published, err)
	}
	t.Logf("selected minutes=%d,%d,%d older anomaly_read=%d/%d published=%d", latest, older, latest, row.AnomalyRead, row.Anomaly, published)
}

func TestGGErrorMinuteRetryReconcilesLateDenominators(t *testing.T) {
	m := ggPublicationFixture(t)
	db, counts := newCountingFakeProdDB(t)
	m.prodDB = db
	now := modelFRTTestNow.Unix()
	at := customerHealthSourceFinalizedThrough(modelFRTTestNow) - 60
	complete := GroupGovernanceErrorMinute{BucketTs: at, ChannelID: 1, Grp: "g", Model: "m", Version: groupGovernanceErrorVersion, CapturedAt: at, ReasonsJSON: "null"}
	if err := m.storeDB.Create(&complete).Error; err != nil {
		t.Fatal(err)
	}
	for i, dimensions := range [][2]string{{"g", "m"}, {" g\t", "\u3000m "}} {
		count := int64(i + 1)
		if i == 0 {
			// A late arrival for an existing, canonical user-minute key.
			if err := m.storeDB.Model(&CapacityUserMinuteSample{}).Where("bucket_ts=?", at).Update("anomaly", 1).Error; err != nil {
				t.Fatal(err)
			}
		} else {
			fact := CapacityUserMinuteSample{BucketTs: at, UserID: count, ChannelID: 1, Grp: dimensions[0], ModelName: dimensions[1], Anomaly: 1}
			if err := m.storeDB.Create(&fact).Error; err != nil {
				t.Fatal(err)
			}
		}
		ggInsertRetryTestDelivery(t, m, at, count, dimensions[0], dimensions[1])
		turn := now + 2*count
		if err := m.rebuildGroupGovernanceErrorMinute(t.Context(), turn); err != nil {
			t.Fatal(err)
		}
		row := ggReadRetryTestMinute(t, m, at)
		if row.Anomaly != count || row.AnomalyRead != count || row.CapturedAt != turn || counts.logs.Load() != count {
			t.Fatalf("late population: read=%d/%d want=%d source reads=%d", row.AnomalyRead, row.Anomaly, count, counts.logs.Load())
		}
		if err := m.rebuildGroupGovernanceErrorMinute(t.Context(), turn+1); err != nil {
			t.Fatal(err)
		}
		if counts.logs.Load() != count || ggReadRetryTestMinute(t, m, at).CapturedAt != turn {
			t.Fatal("a complete normalized minute consumed the next repair turn")
		}
		t.Logf("late population=%d read=%d/%d cumulative source reads=%d after idle turn", count, row.AnomalyRead, row.Anomaly, counts.logs.Load())
	}
}

func TestGGV9DeliveryContradictionsAreReclassified(t *testing.T) {
	m := ggPublicationFixture(t)
	m.prodDB = newFakeProdDB(t)
	now := modelFRTTestNow
	at := customerHealthSourceFinalizedThrough(now) - 60
	if err := m.storeDB.Model(&CapacityUserMinuteSample{}).Where("bucket_ts=?", at).Update("anomaly", 2).Error; err != nil {
		t.Fatal(err)
	}
	old := GroupGovernanceErrorMinute{BucketTs: at, ChannelID: 1, Grp: "g", Model: "m", Version: 9, Anomaly: 2, AnomalyRead: 2, ReasonsJSON: "null", CapturedAt: at}
	if err := m.storeDB.Create(&old).Error; err != nil {
		t.Fatal(err)
	}
	for i, sample := range []struct{ root, fields string }{
		{"fixture-content", `"received_response_headers":false,"failure_stage":"await_response_headers","transport_error":"response_header_timeout","produced_content":true`},
		{"fixture-terminal", `"received_response_headers":true,"received_first_event":false,"failure_stage":"first_event","transport_error":"first_event_timeout","stream_delivery":{"terminal_event_type":"response.completed"}`},
	} {
		raw := `{"request_path":"/v1/responses","attempt_id":"try-1","error_source":"upstream","stream_status":{"error_count":1},` + sample.fields + "}"
		if _, err := m.prodDB.Exec("INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,`group`,request_id,other,prompt_tokens,completion_tokens,quota,is_stream) VALUES(?,1,1,?,2,'m','g',?,?,1,0,50,1)", i+1, at, sample.root, raw); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.rebuildGroupGovernanceErrorMinute(t.Context(), now.Unix()); err != nil {
		t.Fatal(err)
	}
	minute := ggReadRetryTestMinute(t, m, at)
	report, err := m.readGroupGovernanceMetrics(t.Context(), now)
	if err != nil || len(report.Metrics) != 1 {
		t.Fatal(report.Metrics, err)
	}
	metric := report.Metrics[0]
	if minute.Version != groupGovernanceErrorVersion || minute.AnomalyRead != 2 || !metric.ErrorsComplete || metric.Pending != 2 || metric.Errors != 0 {
		t.Fatalf("version=%d read=%d complete=%v pending=%d attributed=%d", minute.Version, minute.AnomalyRead, metric.ErrorsComplete, metric.Pending, metric.Errors)
	}
}
