package customeranalysis

// LatencyInterval is an approximate quantile from the existing histogram.
// A nil UpperMS is the open-ended >10s bucket, not an exact 10s quantile.
type LatencyInterval struct {
	LowerMS int64  `json:"lower_ms"`
	UpperMS *int64 `json:"upper_ms"`
}

func HistogramP95(bins [6]int64, observed int64) *LatencyInterval {
	if observed <= 0 {
		return nil
	}
	var total int64
	for _, n := range bins {
		if n < 0 || total > int64(1<<63-1)-n {
			return nil
		}
		total += n
	}
	if total != observed {
		return nil
	}
	limits := [6]int64{500, 1000, 2000, 5000, 10000, 0}
	// ceil(observed*95/100) without overflowing large counters.
	target := observed/100*95 + (observed%100*95+99)/100
	var sum int64
	for i, n := range bins {
		sum += n
		if sum >= target {
			r := &LatencyInterval{}
			if i > 0 {
				r.LowerMS = limits[i-1]
			}
			if i < 5 {
				upper := limits[i]
				r.UpperMS = &upper
			}
			return r
		}
	}
	return nil
}

type Quality struct {
	Window         Window           `json:"window"`
	Available      bool             `json:"available"`
	Reason         string           `json:"reason,omitempty"`
	Success        int64            `json:"success"`
	Anomaly        int64            `json:"anomaly"`
	Failed         int64            `json:"failed"`
	Attempts       int64            `json:"attempts"`
	UsageRequests  int64            `json:"usage_requests"`
	Observed       int64            `json:"frt_observed"`
	FRTP95         *LatencyInterval `json:"frt_p95"`
	FRTAvailable   bool             `json:"frt_available"`
	PeakUsageRPM   int64            `json:"peak_usage_rpm"`
	PeakAttemptRPM int64            `json:"peak_attempt_rpm"`
	PeakTPM        int64            `json:"peak_tpm"`
}
