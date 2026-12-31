package monitor

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/metering"
	"gorm.io/gorm"
)

func tokenMeterPutEdge(t *testing.T, m *Monitor, id, ref string, at, length int64, keyID, key, encoding string) {
	t.Helper()
	e := NginxRequestEvidence{EventID: tokenMeterProjectionHash(ref), EventMS: at * 1000, Node: "fixture", Route: "/v1/messages", Method: "POST", Status: 200, RequestLength: &length, RequestLengthState: "valid", HMACKeyID: keyID, OneAPIIDHMAC: nginxEvidenceIDHMAC(key, "oneapi-request-id", id), Transport: metering.Transport{ContentEncoding: encoding}}
	if err := m.nginxEvidenceDB.Create(&e).Error; err != nil {
		t.Fatal(err)
	}
}
func tokenMeterDrain(t *testing.T, m *Monitor, now time.Time) {
	t.Helper()
	for i := 0; i < 16; i++ {
		n, err := m.assessTokenMeter(t.Context(), now)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			return
		}
	}
	t.Fatal("assessment kept rescheduling identical evidence")
}
func TestTokenMeterDurablePeerFanout(t *testing.T) {
	m := newTestMonitor(t)
	now := time.Now().Unix()
	control := TokenMeterObservation{SourceEpoch: "archive", LogID: 1, UserID: 1, ChannelID: 10, Model: "text", GroupName: "default", Protocol: "messages", CreatedAt: now - 2*86400}
	var targets []TokenMeterObservation
	for i := range 301 {
		o := control
		o.LogID = int64(10 + i)
		o.CreatedAt = now - 300 + int64(i)
		o.ChannelID = 20
		o.LinkStatus = "linked"
		o.CheckedAt = now - 1
		o.NextCheckAt = now + 86400
		targets = append(targets, o)
	}
	if err := m.storeDB.CreateInBatches(targets, 30).Error; err != nil {
		t.Fatal(err)
	}
	if err := queueTokenMeterPeerChange(m.storeDB, control, now); err != nil {
		t.Fatal(err)
	}
	count := func(want int64) {
		t.Helper()
		var n int64
		if err := m.storeDB.Model(&TokenMeterObservation{}).Where("next_check_at=1").Count(&n).Error; err != nil || n != want {
			t.Fatalf("history rechecks=%d want=%d err=%v", n, want, err)
		}
	}
	if err := m.advanceTokenMeterPeers(t.Context(), "archive", now); err != nil {
		t.Fatal(err)
	}
	count(256)
	// A second controller resumes the persisted cursor, even when the same
	// source cohort changes again while its previous pass is in progress.
	n := &Monitor{storeDB: m.storeDB}
	if err := queueTokenMeterPeerChange(n.storeDB, control, now); err != nil {
		t.Fatal(err)
	}
	if err := n.advanceTokenMeterPeers(t.Context(), "archive", now); err != nil {
		t.Fatal(err)
	}
	count(301)
	for range 2 {
		if err := n.advanceTokenMeterPeers(t.Context(), "archive", now); err != nil {
			t.Fatal(err)
		}
	}
	var active int64
	if err := n.storeDB.Model(&TokenMeterState{}).Where("task GLOB 'peer/*'").Count(&active).Error; err != nil || active != 0 {
		t.Fatal("change did not finish", err)
	}
	t.Log("historical_control_age_days=2 first_pass=256 resumed_total=301 concurrent_change_replayed=true remaining_passes=0")
}

func TestTokenMeterEntryFailureRetriesAfterFinalPhase(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	enableTestNginxEvidence(t, m)
	m.cfg.NginxEvidenceMode = "verified"
	at := time.Now().Unix()/60*60 - 7200
	tokenMeterAddTestLog(t, m, 1, at, 7, 100, 120, "retry-edge")
	if _, err := m.scanTokenMeterPage(t.Context(), "live", time.Unix(at+60, 0), 500); err != nil {
		t.Fatal(err)
	}
	tm := time.Unix(at+7200, 0)
	if err := m.storeDB.Model(&TokenMeterObservation{}).Where("log_id=1").Update("first_checked_at", at).Error; err != nil {
		t.Fatal(err)
	}
	tokenMeterPutEdge(t, m, "retry-edge", "waiting", at, 8000, m.cfg.NginxEvidenceHMACKeyID, m.cfg.NginxEvidenceHMACKey, "identity")
	if err := m.nginxEvidenceDB.Callback().Query().Before("gorm:query").Register("fixture:unavailable", func(db *gorm.DB) { _ = db.AddError(fmt.Errorf("isolated read unavailable")) }); err != nil {
		t.Fatal(err)
	}
	if _, err := m.assessTokenMeter(t.Context(), tm); err != nil {
		t.Fatal(err)
	}
	if err := m.nginxEvidenceDB.Callback().Query().Remove("fixture:unavailable"); err != nil {
		t.Fatal(err)
	}
	var o TokenMeterObservation
	if err := m.storeDB.Where("log_id=1").Take(&o).Error; err != nil || o.NextCheckAt != tm.Unix()+60 || o.LinkStatus != "source_failed" {
		t.Fatal("transient read was not retried", err, o.LinkStatus, o.NextCheckAt)
	}
	if _, err := m.assessTokenMeter(t.Context(), tm.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Where("log_id=1").Take(&o).Error; err != nil || o.LinkStatus != "linked" {
		t.Fatal("existing edge did not recover", err, o.LinkStatus)
	}
	t.Log("journal_already_consumed=true new_edge_events=0 final_phase_read_retry_seconds=60 recovered=true")
}

func TestTokenMeterRevisesOnEntryAndCorrection(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	enableTestNginxEvidence(t, m)
	m.cfg.NginxEvidenceMode = "verified"
	at := time.Now().Unix()/60*60 - 120
	now := time.Unix(at+120, 0)
	k, key := m.cfg.NginxEvidenceHMACKeyID, m.cfg.NginxEvidenceHMACKey
	m.cfg.NginxEvidencePreviousHMACKeyID, m.cfg.NginxEvidencePreviousHMACKey = "previous", strings.Repeat("x", 32)
	for i := range 4 {
		id := int64(100 + i)
		channel := int64(10 + i)
		ts := at - 5 + int64(i)
		prompt := int64(1000 + i*10)
		if i == 3 {
			prompt = 50000
			ts = at
		}
		rid := fmt.Sprintf("fixture-%d", id)
		tokenMeterAddTestLog(t, m, id, ts, channel, prompt, prompt+20, rid)
		if err := m.storeDB.Create(&FinanceChannelDomainPeriod{ChannelID: int(channel), FromHourTs: at/3600*3600 - 3600, Domain: fmt.Sprintf("svc-%d.example", i)}).Error; err != nil {
			t.Fatal(err)
		}
		m.cfg.TokenMeterVerifiedSources = append(m.cfg.TokenMeterVerifiedSources, tokenMeterVerifiedSource{Epoch: "source-test", Domain: fmt.Sprintf("svc-%d.example", i), Group: fmt.Sprintf("provider-%d", i), From: at - 3600, To: at + 86400})
		if i != 3 {
			tokenMeterPutEdge(t, m, rid, rid, ts, 8000, k, key, "identity")
		}
	}
	if _, err := m.scanTokenMeterPage(t.Context(), "live", now, 500); err != nil {
		t.Fatal(err)
	}
	tokenMeterDrain(t, m, now)
	if len(tokenMeterTestFacts(t, m)) != 0 {
		t.Fatal("unlinked candidate acquired responsibility")
	}
	tokenMeterPutEdge(t, m, "fixture-other", "unrelated", at, 8000, k, key, "identity")
	tokenMeterDrain(t, m, now.Add(time.Second))
	if len(tokenMeterTestFacts(t, m)) != 0 {
		t.Fatal("unrelated edge joined by size/time")
	}
	tokenMeterPutEdge(t, m, "fixture-103", "late", at, 8000, "previous", m.cfg.NginxEvidencePreviousHMACKey, "identity")
	tokenMeterDrain(t, m, now.Add(2*time.Second))
	fs := tokenMeterTestFacts(t, m)
	if len(fs) != 1 || fs[0].Revision != 1 || fs[0].EvidenceGrade != "correlated" || fs[0].EstimateLow == nil || *fs[0].EstimateLow != 48980 || fs[0].ActualQuota == nil || *fs[0].ActualQuota != 50020 {
		t.Fatalf("expected one correlated finding, got %d", len(fs))
	}
	saved := fs[0]
	if err := m.nginxEvidenceDB.Exec("DELETE FROM nginx_request_evidences WHERE event_id=?", tokenMeterProjectionHash("late")).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := m.assessTokenMeter(t.Context(), now.Add(5*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if fs = tokenMeterTestFacts(t, m); len(fs) != 1 || fs[0].ResultHash != saved.ResultHash {
		t.Fatal("retained witness changed after normal edge expiration")
	}
	tokenMeterPutEdge(t, m, "fixture-103", "conflicting", at, 7900, k, key, "identity")
	tokenMeterDrain(t, m, now.Add(5*time.Minute+time.Second))
	if fs = tokenMeterTestFacts(t, m); len(fs) != 0 {
		t.Fatal("conflict kept a current financial contribution")
	}
	var revisions []TokenMeterFinding
	if err := m.storeDB.Where("log_id=103").Order("revision").Find(&revisions).Error; err != nil || len(revisions) != 2 || !revisions[1].Current || revisions[1].Risk || !strings.Contains(revisions[1].EvidenceJSON, tokenMeterProjectionHash("late")) || !strings.Contains(revisions[1].EvidenceJSON, tokenMeterProjectionHash("conflicting")) {
		t.Fatal("missing withdrawal or witnesses", err)
	}
	// Verify both orders: cleanup may not preempt the outstanding comparison.
	if err := m.cleanupTokenMeter(t.Context(), now.Add(8*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	var pending int64
	if err := m.storeDB.Model(&TokenMeterObservation{}).Where("next_phase BETWEEN 1 AND 3").Count(&pending).Error; err != nil || pending != 4 {
		t.Fatal("pending controls or target lost", pending, err)
	}
	tokenMeterDrain(t, m, now.Add(8*24*time.Hour))
	if err := m.cleanupTokenMeter(t.Context(), now.Add(8*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	var count int64
	if err := m.storeDB.Model(&TokenMeterObservation{}).Count(&count).Error; err != nil || count != 0 {
		t.Fatal("normal facts did not expire", err)
	}
	var frozen struct {
		Usage      metering.Snapshot
		Assessment metering.Assessment
	}
	if json.Unmarshal([]byte(revisions[0].EvidenceJSON), &frozen) != nil || len(frozen.Assessment.Reference.Samples) != 3 {
		t.Fatal("reference operands missing")
	}
	quote, why := metering.Quote(frozen.Usage, frozen.Assessment.Reference.High)
	if quote == nil || saved.EstimateLow == nil || *saved.ActualQuota-*quote != *saved.EstimateLow {
		t.Fatal("expired controls broke replay", why)
	}
	t.Log("entry_before_and_after=true earlier_key_join=true unrelated_ignored=true exact_references=3 revisions=2 current_contributions_after_conflict=0 frozen_after_7d=true")
}

// The protected archive is optional in developer CI. It is the same signed
// single-customer input used by the independent full-retrospective test.
// Only identifiers and the absolute clock are replaced in this isolated source.
func TestTokenMeterArchivedLateEntry(t *testing.T) {
	root := os.Getenv("TOKEN_METER_ARCHIVE")
	if root == "" {
		t.Skip("requires original archive")
	}
	type row struct {
		Channel      int64  `json:"channel_id"`
		RID          string `json:"request_id"`
		At           int64  `json:"created_at"`
		Model, Group string
		Stream       bool  `json:"is_stream"`
		Prompt       int64 `json:"input_tokens"`
		Output       int64 `json:"output_tokens"`
		Quota        int64
		Other        json.RawMessage
	}
	type edge struct {
		RID    string          `json:"oneapi_request_id"`
		Length json.RawMessage `json:"request_length"`
		Path   string          `json:"uri"`
		Status string
	}
	history, controls := []row{}, []row{}
	lengths := map[string]int64{}
	decode := func(path string, dst any) error {
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		return json.NewDecoder(f).Decode(dst)
	}
	if err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		switch {
		case d.Name() == "history.json" || d.Name() == "controls.json":
			var v struct{ Rows []row }
			if err := decode(p, &v); err != nil {
				return err
			}
			if d.Name() == "history.json" {
				history = v.Rows
			} else {
				controls = v.Rows
			}
		case strings.HasSuffix(d.Name(), "nginx-candidates.json"):
			var v struct{ Rows []edge }
			if err := decode(p, &v); err != nil {
				return err
			}
			for _, e := range v.Rows {
				n := metering.Number(e.Length, true, true).Int64()
				if n != nil && *n > 0 && e.Path == "/v1/messages" && e.Status == "200" {
					if old, ok := lengths[e.RID]; ok && old != *n {
						lengths[e.RID] = -1
					} else {
						lengths[e.RID] = *n
					}
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatal("restricted archive read failed")
	}
	m := tokenMeterTestMonitor(t)
	enableTestNginxEvidence(t, m)
	m.cfg.NginxEvidenceMode = "verified"
	project := func(r row) TokenMeterObservation {
		return m.tokenMeterObservation("source-test", tokenMeterSourceRow{model: sql.NullString{String: r.Model, Valid: true}, other: r.Other, prompt: sql.NullString{String: fmt.Sprint(r.Prompt), Valid: true}, output: sql.NullString{String: fmt.Sprint(r.Output), Valid: true}}, r.At)
	}
	type candidate struct {
		r row
		o TokenMeterObservation
		s metering.Snapshot
	}
	normalized := func(rows []row) []candidate {
		var out []candidate
		for _, r := range rows {
			if r.Model != "claude-opus-5" || lengths[r.RID] <= 0 {
				continue
			}
			o := project(r)
			var s metering.Snapshot
			if json.Unmarshal([]byte(o.UsageJSON), &s) != nil || s.Total == nil || s.Output == nil || len(s.FormatErrors) > 0 || o.Route != "/v1/messages" {
				continue
			}
			q, _ := metering.Quote(s, nil)
			if q == nil || *q != r.Quota {
				continue
			}
			out = append(out, candidate{r, o, s})
		}
		return out
	}
	var target, control row
	cs := normalized(controls)
outer:
	for _, h := range normalized(history) {
		for _, c := range cs {
			dt := c.r.At - h.r.At
			diff := lengths[h.r.RID] - lengths[c.r.RID]
			if h.r.Channel == c.r.Channel || dt < -120 || dt > 0 || diff < -64 || diff > 64 || h.r.Group != c.r.Group || h.r.Stream != c.r.Stream || h.o.MappedModel != c.o.MappedModel || h.o.ConfigVersion != c.o.ConfigVersion || h.o.PriceJSON != c.o.PriceJSON || h.o.Subject != c.o.Subject || *h.s.Total < 20000 || *c.s.Total < 1 || *h.s.Total / *c.s.Total < 5 {
				continue
			}
			target, control = h.r, c.r
			break outer
		}
	}
	if target.At == 0 {
		t.Fatal("archive contains no eligible independent pair")
	}
	at := time.Now().Unix()/60*60 - 100
	now := time.Unix(at+100, 0)
	for i, r := range []row{control, target} {
		rid := fmt.Sprintf("archived-fixture-%d", i)
		_, err := m.prodDB.Exec("INSERT INTO logs VALUES(?,?,2,42,?,?,?,?,?,?,?,?,?)", i+1, at+r.At-target.At, r.Channel, r.Model, r.Group, r.Prompt, r.Output, r.Quota, r.Stream, rid, string(r.Other))
		if err != nil {
			t.Fatal("source fixture write failed")
		}
		if i == 0 {
			tokenMeterPutEdge(t, m, rid, rid, at+r.At-target.At, lengths[r.RID], m.cfg.NginxEvidenceHMACKeyID, m.cfg.NginxEvidenceHMACKey, "missing")
		}
	}
	if _, err := m.scanTokenMeterPage(t.Context(), "live", now, 500); err != nil {
		t.Fatal(err)
	}
	tokenMeterDrain(t, m, now)
	if len(tokenMeterTestFacts(t, m)) != 0 {
		t.Fatal("late reference used before arrival")
	}
	tokenMeterPutEdge(t, m, "archived-fixture-1", "archive-target", at, lengths[target.RID], m.cfg.NginxEvidenceHMACKeyID, m.cfg.NginxEvidenceHMACKey, "missing")
	tokenMeterDrain(t, m, now.Add(time.Second))
	f := tokenMeterTestFacts(t, m)
	if len(f) != 1 || f[0].Revision != 1 || f[0].EstimateLow != nil || f[0].EvidenceGrade != "inferred" {
		t.Fatal("archive late join did not create an inferred, unpriced finding")
	}
	before := f[0].ResultHash
	tokenMeterDrain(t, m, now.Add(11*time.Minute))
	f = tokenMeterTestFacts(t, m)
	if len(f) != 1 || f[0].ResultHash != before || f[0].Revision != 1 {
		t.Fatal("unchanged archived evidence created duplicate revision")
	}
	t.Log("archived_source_pair=2 original_numeric_and_price_fields=true customer_alias=1 relative_timestamps_preserved=true delayed_join_before=0 after=1 repeated_revision=1 single_control_loss=null")
}
