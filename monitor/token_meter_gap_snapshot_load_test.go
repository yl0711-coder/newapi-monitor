package monitor

import (
	"database/sql"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

// Back up the real three-store topology with a partially checked selector.
// Replay the backup in a different directory without copying live state.
func TestTokenMeterRepairThreeStoreLoad(t *testing.T) {
	paths := newTokenMeterStorePaths(t)
	m := openTokenMeterTestStore(t, paths, paths.meter)
	defer closeTokenMeterTestStore(t, m)
	m.cfg.SessionSecret = randomSecret()
	m.cfg.StoreBackupEnabled = true
	m.cfg.StoreBackupDir = t.TempDir()
	m.cfg.StoreBackupRetention = 2
	m.cfg.TokenMeterEnabled = true
	m.cfg.UsageFactsHistorySourceEpoch = "load-source"
	m.cfg.BackgroundSourceMinStartIntervalMS = 1
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "synthetic.db"))
	rvCheck(t, err)
	defer db.Close()
	_, err = db.Exec(tokenMeterSourceFixture)
	rvCheck(t, err)
	m.prodDB = db
	stop := tokenMeterChannelProbe(t, m)
	defer stop()
	routes := gin.New()
	m.RegisterRoutes(routes)
	now := time.Now().Truncate(time.Minute)
	from := seedGapManifest(t, m, now, 501, 60, 0)
	m.cfg.TokenMeterPageSize = 128
	ctx := t.Context()
	var live int64
	turn := func() {
		t.Helper()
		live++
		tokenMeterAddTestLog(t, m, 100000+live, now.Unix()-5, 7, 100, 120, "")
		m.runTokenMeterSourceRound(ctx, now)
		_, err := m.assessTokenMeter(ctx, now)
		rvCheck(t, err)
		now = now.Add(time.Minute)
	}
	for range 40 {
		turn()
		_, p := gapProgress(t, m, from)
		if p.Verify && p.Check.Rows > 0 {
			break
		}
	}
	mid, p := gapProgress(t, m, from)
	if !p.Verify || p.Check.Rows <= 0 || p.Check.Rows >= 501 || mid.Through != 0 {
		t.Fatal("missing partial range", mid, p)
	}
	published := now.Unix() - 1
	rvCheck(t, m.tokenMeterStore().Create(&TokenMeterFinding{SourceEpoch: m.cfg.UsageFactsHistorySourceEpoch, LogID: 300001, UserID: 7, Revision: 1, Current: true, Risk: true, PublishedAt: published, OccurredAt: published, RulesJSON: "[]"}).Error)
	type result struct {
		path string
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		path, err := m.createStoreBackupSet(ctx, time.Now(), true, true)
		ch <- result{path, err}
		close(ch)
	}()
	defer func() { <-ch }()
	// The scheduler deliberately defers the gap lane during snapshot.
	// Exercise independent foreground reads and live/assessment work.
	sample := func() {
		t.Helper()
		w := wbRequest(m, routes, "/channels/report?hours=24", nil, "local-review", roleRoot)
		var rep ChannelManagementReport
		rvCheck(t, json.Unmarshal(w.Body.Bytes(), &rep))
		var count, tokens int64
		for _, d := range rep.Domains {
			count += d.Usage.Requests
			tokens += d.Usage.Tokens
		}
		if w.Code != 200 || count != 24000 || tokens != 2400000 {
			t.Fatal("channel totals", w.Code, count, tokens)
		}
		rule := acTestRule()
		rule.Scope, rule.Kind = "7", "token"
		batch := m.acTokens(m.storeDB, rule, acCursor{}, published+1, true)
		if (batch.Status != "partial" && batch.Status != "ok") || len(batch.Facts) != 1 || !batch.Facts[0].Hit || batch.Facts[0].Through != published {
			t.Fatal("cross-store candidate", batch.Status, len(batch.Facts))
		}
		t.Logf("phase=%s channel=%d requests=%d tokens=%d alert=%s candidates=%d", m.tokenBackupPhase(), w.Code, count, tokens, batch.Status, len(batch.Facts))
	}
	sample()
	turn()
	backup := <-ch
	rvCheck(t, backup.err)
	set, err := verifyStoreBackupSetManifest(ctx, backup.path)
	rvCheck(t, err)
	if set.Meter == nil || set.Main == nil || set.Facts == nil || set.Version != 2 {
		t.Fatal("incomplete backup")
	}
	dst := t.TempDir()
	rvCheck(t, RestoreStoreBackupSet(ctx, backup.path, dst, "main.db", "facts.db"))
	rp := tokenMeterStorePaths{filepath.Join(dst, "main.db"), filepath.Join(dst, "facts.db"), filepath.Join(dst, tokenMeterStoreFile)}
	restored := openTokenMeterTestStore(t, rp, rp.meter)
	defer closeTokenMeterTestStore(t, restored)
	restored.cfg.TokenMeterEnabled = true
	restored.cfg.TokenMeterPageSize = m.cfg.TokenMeterPageSize
	restored.cfg.TokenMeterRepairGap = m.cfg.TokenMeterRepairGap
	restored.cfg.UsageFactsHistorySourceEpoch = m.cfg.UsageFactsHistorySourceEpoch
	restored.cfg.BackgroundSourceMinStartIntervalMS = 1
	restored.prodDB = db
	verifyRestoredGap(t, m, restored, from, now, turn)
	drainGapQueue(t, m, now)
	sample()
	states, err := tokenMeterStates(m.tokenMeterStore(), m.cfg.UsageFactsHistorySourceEpoch)
	rvCheck(t, err)
	flow := m.tokenFlow()
	t.Logf("three-store checkpoint=%d live=%d added=%d assessed=%d liveThrough=%d ingestThrough=%d", p.Check.Rows, live, flow.Added, flow.First, states["live"].Through, states["ingest"].Through)
	if flow.Added != 501+live || flow.First < 501+live || states["live"].Through != now.Unix()-60 || states["ingest"].Through != now.Unix()-60-tokenMeterSealDelay {
		t.Fatal("lost ordinary progress", states, flow)
	}
}

func verifyRestoredGap(t *testing.T, m, restored *Monitor, from int64, now time.Time, turn func()) {
	t.Helper()
	s, p := gapProgress(t, restored, from)
	if s.Through != 0 || p.Check.Rows == 0 || p.Added != 501 {
		t.Fatal("bad restored checkpoint", s, p)
	}
	for i := range 64 {
		turn()
		restored.runTokenGapSlot(t.Context(), now.Add(time.Duration(i)*time.Minute), 128)
		a, _ := gapProgress(t, m, from)
		b, _ := gapProgress(t, restored, from)
		if a.Through != 0 && b.Through != 0 {
			break
		}
	}
	for _, store := range []*Monitor{m, restored} {
		s, p := gapProgress(t, store, from)
		a, b, c, d := gapSourceCounts(t, store, from, from+60)
		t.Logf("restored=%t rows=%d/%d quota=%d/%d claims=%d manifest=%d", store == restored, a, b, c, d, s.LeaseGeneration, p.Wire.Rows)
		if s.Through != from+60 || a != 501 || b != 501 || c != 60120 || c != d || p.Wire.Rows != 501 || p.Restarts != 0 || p.Added != 501 {
			t.Fatal("incomplete reconciliation", s, p)
		}
	}
}
