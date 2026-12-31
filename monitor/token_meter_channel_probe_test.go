package monitor

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func tokenMeterChannelProbe(t *testing.T, m *Monitor) func() {
	t.Helper()
	m.cfg.StabilityEnabled = true
	m.cfg.StabilityRetentionDays = 90
	const count = 120
	var snaps []ChannelSnap
	var rows []StabilityHourSample
	now := time.Now().Truncate(time.Hour).Unix()
	for i := 0; i < count; i++ {
		id := 2000 + i
		snaps = append(snaps, ChannelSnap{ID: id, Name: fmt.Sprintf("ch-%03d", id), Type: 1, Vendor: "V", BaseDomain: fmt.Sprintf("check-%02d.example", i%24), Status: 1, Groups: "review-sample", Models: "review", UpdatedAt: now - 86400})
		for h := 2; h <= 21; h++ {
			rows = append(rows, StabilityHourSample{HourTs: now - int64(3600*h), ChannelID: id, ModelName: "review", Grp: "review-sample", Success: 10, Tokens: 1000, Quota: 500000})
		}
	}
	rvCheck(t, m.storeDB.CreateInBatches(&snaps, 40).Error)
	rvCheck(t, m.storeDB.CreateInBatches(&rows, 50).Error)
	r := gin.New()
	m.RegisterRoutes(r)
	sample := func(i int) {
		start := time.Now()
		phase := m.tokenBackupPhase()
		w := wbRequest(m, r, "/channels/report?hours=24", nil, "local-review", roleRoot)
		elapsed := time.Since(start)
		var rep ChannelManagementReport
		err := json.Unmarshal(w.Body.Bytes(), &rep)
		var req, tokens int64
		var domains int
		for _, d := range rep.Domains {
			if len(d.Domain) > 6 && d.Domain[:6] == "check-" {
				domains++
				req += d.Usage.Requests
				tokens += d.Usage.Tokens
			}
		}
		t.Logf("channel_sample n=%d phase=%s http=%d us=%d domains=%d requests=%d tokens=%d", i, phase, w.Code, elapsed.Microseconds(), domains, req, tokens)
		if w.Code != 200 || err != nil || domains != 24 || req != 24000 || tokens != 2400000 || elapsed >= 6*time.Second {
			t.Errorf("channel response code=%d duration=%s decode=%v domains=%d req=%d tokens=%d prefix=%.180s", w.Code, elapsed, err, domains, req, tokens, w.Body.String())
		}
	}
	sample(0)
	sample(1)
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(5 * time.Second)
		defer tick.Stop()
		for i := 2; ; i++ {
			select {
			case <-stop:
				return
			case <-tick.C:
				sample(i)
			}
		}
	}()
	return func() { close(stop); <-done }
}

func TestTokenMeterChannelProbe(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	defer m.Close()
	m.cfg.SessionSecret = randomSecret()
	stop := tokenMeterChannelProbe(t, m)
	defer stop()
}
