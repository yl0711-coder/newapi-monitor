package monitor

import (
	"database/sql"
	"fmt"
	"gorm.io/gorm"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestTokenMeterCompactParity(t *testing.T) {
	// A legacy string value can coincide with an encoding field name.
	const old = `{"config_version":"data","mapped_model":"tm_v"}`
	if got, err := tokenUsage(old); err != nil || got != old {
		t.Fatal("legacy field value confused with envelope", err)
	}
	m := tokenMeterTestMonitor(t)
	defer m.Close()
	now := time.Now().Truncate(time.Minute).Unix()
	const epoch = "source-test"
	text := func(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }
	var raw, packed []TokenMeterObservation
	var before, after int
	var risks int
	for i := range 360 {
		amount := int64(120 + i%7)
		stream := i%2 == 0
		r := tokenMeterSourceRow{id: 9007199254740993 + int64(i), at: now - 120, user: sql.NullInt64{Int64: 42, Valid: true}, channel: sql.NullInt64{Int64: 7, Valid: true}, model: text("model-a"), group: text("g"), request: text(fmt.Sprintf("request-%d", i)), prompt: text("100"), output: text("10"), quota: &amount, stream: &stream, other: []byte(tokenMeterPriceFixture)}
		switch i % 12 {
		case 0:
			r.prompt = sql.NullString{}
		case 1:
			r.prompt = text("0")
		case 2:
			r.output = text("0")
		case 3:
			r.other = nil
		case 4:
			r.oversize = true
		case 5:
			r.other = []byte(strings.Replace(tokenMeterPriceFixture, `"model_ratio":1`, `"model_ratio":1.000000000000001`, 1))
		case 6:
			r.quota = nil
		case 7:
			r.prompt = text("10000000")
		case 8:
			r.prompt = text("not-numeric")
		case 9:
			r.other = []byte(strings.Replace(tokenMeterPriceFixture, `"cache_tokens":0`, `"cache_tokens":120`, 1))
		case 10:
			r.other = []byte(strings.Replace(tokenMeterPriceFixture, `"v1"`, `"v2"`, 1))
		}
		left := m.tokenMeterObservation(epoch, r, now)
		right := left
		right.UsageJSON = packTokenUsage(left.UsageJSON)
		before += len(left.UsageJSON)
		after += len(right.UsageJSON)
		got, err := tokenUsage(right.UsageJSON)
		rvCheck(t, err)
		if got != left.UsageJSON || strings.Contains(got, "fixture-must-never") {
			t.Fatal("evidence changed", i)
		}
		raw = append(raw, left)
		packed = append(packed, right)
		a, b := tokenMeterResultRow{PageUsage: got}, tokenMeterResultRow{PageUsage: right.UsageJSON}
		rvCheck(t, a.readPageUsage())
		rvCheck(t, b.readPageUsage())
		a.PageUsage, b.PageUsage = "", ""
		if !reflect.DeepEqual(a, b) {
			t.Fatal("report changed", i)
		}
		edge := tokenMeterEntry{Status: "pending"}
		for _, delta := range []int64{0, 300, 600, 3600, 86401} {
			l, err := m.decideTokenMeter(t.Context(), left, edge, now+delta)
			rvCheck(t, err)
			c, err := m.decideTokenMeter(t.Context(), right, edge, now+delta)
			rvCheck(t, err)
			if !reflect.DeepEqual(l.f, c.f) || !reflect.DeepEqual(l.ref, c.ref) || l.o.CheckHash != c.o.CheckHash || l.o.NextCheckAt != c.o.NextCheckAt || l.o.PriceJSON != c.o.PriceJSON || l.o.AssessmentJSON != c.o.AssessmentJSON {
				t.Fatal("different assessment", i, delta)
			}
			if c.f.Risk {
				risks++
			}
			left, right = l.o, c.o
		}
	}
	if after >= before || raw[0].InputHash == raw[1].InputHash {
		t.Fatal("compression or missing vs zero")
	}
	t.Logf("rows=%d decisions=%d risky=%d before=%d after=%d", len(raw), 5*len(raw), risks, before, after)
	for _, bad := range []string{strings.Replace(packed[2].UsageJSON, `"tm_v":1`, `"tm_v":2`, 1), packed[2].UsageJSON[:len(packed[2].UsageJSON)-6] + `"}`, strings.Replace(packed[2].UsageJSON, `"total":`, `"wrong":`, 1)} {
		if _, err := tokenUsage(bad); err == nil {
			t.Fatal("accepted corrupt projection")
		}
	}
	a, aw := tokenProjectionCost(t, raw, now)
	b, bw := tokenProjectionCost(t, packed, now)
	if b >= a || bw >= aw {
		t.Fatal("no physical savings", a, b, aw, bw)
	}
}
func tokenProjectionCost(t *testing.T, rows []TokenMeterObservation, now int64) (int64, int64) {
	t.Helper()
	m := tokenMeterTestMonitor(t)
	defer m.Close()
	db := m.storeDB
	var path string
	rvCheck(t, db.Raw("SELECT file FROM pragma_database_list WHERE name='main'").Scan(&path).Error)
	size := func() int64 {
		var n int64
		rvCheck(t, db.Raw("SELECT page_size*page_count FROM pragma_page_size,pragma_page_count").Scan(&n).Error)
		return n
	}
	base := size()
	rvCheck(t, db.Exec("PRAGMA wal_checkpoint(TRUNCATE)").Error)
	var added int64
	start := time.Now()
	write := func(tx *gorm.DB) error { return m.persistTokenMeterPageFacts(tx, "source-test", rows, now, &added) }
	rvCheck(t, db.Transaction(write))
	elapsed := time.Since(start)
	info, e := os.Stat(path + "-wal")
	rvCheck(t, e)
	used := size() - base
	if added != int64(len(rows)) {
		t.Fatal(added)
	}
	rvCheck(t, db.Exec("CREATE TRIGGER no_replay BEFORE INSERT ON token_meter_observations BEGIN SELECT RAISE(ABORT,'redundant insert'); END").Error)
	added = 0
	start = time.Now()
	rvCheck(t, db.Transaction(write))
	if added != 0 {
		t.Fatal(added)
	}
	t.Logf("rows=%d storage_growth=%d wal=%d insert_with_indexes=%s identical_replay=%s", len(rows), used, info.Size(), elapsed, time.Since(start))
	return used, info.Size()
}

func TestTokenMeterWakeDuringDecision(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	enableTestNginxEvidence(t, m)
	cfg := &m.cfg
	cfg.NginxEvidencePreviousHMACKeyID = "test-key-v0"
	cfg.NginxEvidencePreviousHMACKey = strings.Repeat("previous-", 5)
	now := time.Now().Truncate(time.Minute)
	at := now.Unix() - tokenMeterObservationRetention - 60
	const epoch = "source-test"
	tokenMeterAddTestLog(t, m, 1, at, 7, 100, 120, "fixture-ticket")
	_, err := m.scanTokenMeterPage(t.Context(), "live", time.Unix(at+60, 0), 500)
	rvCheck(t, err)
	tokenMeterDrain(t, m, now.Add(-time.Minute))
	db := m.storeDB
	read := func() TokenMeterObservation { var o TokenMeterObservation; rvCheck(t, db.Take(&o).Error); return o }
	for _, reason := range []int64{tokenWakeRule, tokenWakePeer, tokenWakeVendor} {
		rvCheck(t, db.Model(&TokenMeterObservation{}).Where("log_id=1").Updates(tokenWake(reason)).Error)
	}
	prev := read()
	tokenMeterPutEdge(t, m, "fixture-ticket", "prev", at, 8000, cfg.NginxEvidencePreviousHMACKeyID, cfg.NginxEvidencePreviousHMACKey, "identity")
	tokenMeterPutEdge(t, m, "fixture-ticket", "live", at, 8000, cfg.NginxEvidenceHMACKeyID, cfg.NginxEvidenceHMACKey, "identity")
	rvCheck(t, db.Exec("CREATE TRIGGER stop_wake BEFORE UPDATE OF wake_reasons ON token_meter_observations BEGIN SELECT RAISE(ABORT,'injected'); END").Error)
	if err = m.wakeTokenMeterEntries(t.Context(), epoch, now); err == nil || read().WorkVersion != prev.WorkVersion {
		t.Fatal("partial wake")
	}
	rvCheck(t, db.Exec("DROP TRIGGER stop_wake").Error)
	rvCheck(t, m.wakeTokenMeterEntries(t.Context(), epoch, now))
	queued := read()
	if queued.WorkVersion != prev.WorkVersion+1 || queued.NextCheckAt != 2 || queued.WakeReasons != 15 {
		t.Fatal("lost priority, key, cause or journal", queued.WorkVersion, queued.NextCheckAt, queued.WakeReasons)
	}
	stale, e := m.decideTokenMeter(t.Context(), queued, tokenMeterEntry{Status: "pending"}, now.Unix())
	rvCheck(t, e)
	tokenMeterPutEdge(t, m, "fixture-ticket", "next", at, 8050, cfg.NginxEvidenceHMACKeyID, cfg.NginxEvidenceHMACKey, "identity")
	rvCheck(t, m.wakeTokenMeterEntries(t.Context(), epoch, now))
	rvCheck(t, persistTokenMeterDecisionAgainst(db, &stale, nil))
	if stale.saved || read().WorkVersion != queued.WorkVersion+1 || read().WakeReasons != 15 {
		t.Fatal("stale work cleared a newer ticket")
	}
	_, err = m.expireTokenMeterBatch(t.Context(), at+1, true)
	rvCheck(t, err)
	m = verify17Restart(t, m)
	db = m.storeDB
	if read().WakeReasons != 15 || read().NextCheckAt != 2 {
		t.Fatal("restart lost review")
	}
	enableTestNginxEvidence(t, m)
	tokenMeterDrain(t, m, now)
	current := read()
	if current.WakeReasons != 0 || current.NextCheckAt <= 2 || current.CheckedAt != now.Unix() {
		t.Fatal("ticket not cleared after decision", current.WakeReasons, current.NextCheckAt)
	}
}
