package monitor

import (
	"fmt"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
)

// Configured waiting is separate from the proven watermark and lag_seconds.
// These values never move a cursor or certify an uncollected interval.
type ReportTiming struct {
	FinalizeDelaySeconds  int64 `json:"finalize_delay_seconds"`
	AlignmentSeconds      int64 `json:"alignment_seconds"`
	CollectionPollSeconds int64 `json:"collection_poll_seconds"`
}

// reportStageTiming is a deliberately small, response-header-only timing
// contract shared by local report endpoints. It keeps operational phases out
// of the business JSON while allowing browser and reverse-proxy traces to
// distinguish admission, local reads, decoding, attribution, and rendering.
type reportStageTiming struct {
	Name     string
	Duration time.Duration
}

func writeReportServerTiming(c *gin.Context, total time.Duration, stages ...reportStageTiming) {
	if c == nil {
		return
	}
	parts := make([]string, 0, len(stages)+1)
	for _, stage := range stages {
		if stage.Name == "" {
			continue
		}
		parts = append(parts, fmt.Sprintf("%s;dur=%.1f", stage.Name, float64(stage.Duration.Microseconds())/1000))
	}
	parts = append(parts, fmt.Sprintf("total;dur=%.1f", float64(total.Microseconds())/1000))
	c.Header("Server-Timing", strings.Join(parts, ", "))
}

func (m *Monitor) rejectionReportTiming() ReportTiming {
	poll := int64(m.cfg.CloudWatchPreRoutePollSeconds)
	if poll <= 0 {
		poll = 300
	}
	live := min(max(int64(m.cfg.CloudWatchPreRouteLivePollSeconds), 60), poll)
	return ReportTiming{int64(cloudWatchPreRouteFinalizeDelay / time.Second), 60, live}
}

func (m *Monitor) modelReportTiming(rejections bool) ReportTiming {
	t := ReportTiming{metricFinalizeDelaySec, 60, metricFinalizeRunEverySec}
	if m.cfg.CapacityEnabled {
		t = ReportTiming{0, 60, max(10, int64(m.cfg.SampleSeconds))}
	}
	if m.cfg.CustomerHealthSourceEnabled {
		t = ReportTiming{int64(customerHealthSourceFinalizeDelay / time.Second), 60, int64(m.customerHealthSourcePollEvery() / time.Second)}
	}
	if rejections && m.cfg.CloudWatchPreRouteEnabled {
		r := m.rejectionReportTiming()
		t.FinalizeDelaySeconds = max(t.FinalizeDelaySeconds, r.FinalizeDelaySeconds)
		t.CollectionPollSeconds = max(t.CollectionPollSeconds, r.CollectionPollSeconds)
	}
	return t
}
