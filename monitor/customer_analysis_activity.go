package monitor

import "gorm.io/gorm"

// analysisActivity summarizes when a customer (or account) last and first used
// the platform inside the locally published history. It answers "has this
// customer gone quiet" without comparing two windows. Everything is bounded by
// the published watermark; usage before the local history floor is unknown, so
// the earliest day is reported together with that floor.
type analysisActivity struct {
	Available bool `json:"available"`
	// Used is false when no usage exists in the published history at all.
	Used bool `json:"used"`
	// LastActiveTs is the start of the last bucket with usage. Precision is
	// "hour" when it falls in the retained hourly detail, otherwise "day".
	LastActiveTs int64  `json:"last_active_ts,omitempty"`
	Precision    string `json:"precision,omitempty"`
	// FirstDayTs is the earliest day with usage; when it equals HistoryFromTs
	// the customer may have used the platform before local history begins.
	FirstDayTs    int64 `json:"first_day_ts,omitempty"`
	HistoryFromTs int64 `json:"history_from_ts"`
	ThroughTs     int64 `json:"through_ts"`
	// IdleDays counts whole published days after the last active day.
	IdleDays int `json:"idle_days"`
}

type analysisUserActivity struct {
	FirstDay, LastDay, LastHour int64
}

// analysisRecentHourSpan covers the retained hourly detail (8 days by default).
const analysisRecentHourSpan = 8 * 86400

// loadAnalysisActivity reads per-user first/last usage from the member day
// proofs (primary key user_id,date_ts) and the recent hourly facts. Only rows
// with usage inside [from, through) count.
func loadAnalysisActivity(tx *gorm.DB, ids []int64, from, through int64) (map[int64]analysisUserActivity, error) {
	out := map[int64]analysisUserActivity{}
	if len(ids) == 0 || through <= from {
		return out, nil
	}
	for start := 0; start < len(ids); start += customerAnalysisIDChunk {
		chunk := ids[start:min(start+customerAnalysisIDChunk, len(ids))]
		var days []struct {
			UserID            int64
			FirstDay, LastDay int64
		}
		if err := tx.Model(&UsageFactMemberDayState{}).
			Select("user_id, MIN(date_ts) first_day, MAX(date_ts) last_day").
			Where("user_id IN ? AND requests > 0 AND content_hash <> '' AND date_ts >= ? AND date_ts < ?", chunk, usageFactDayStart(from), usageFactDayStart(through)).
			Group("user_id").Scan(&days).Error; err != nil {
			return nil, err
		}
		for _, d := range days {
			a := out[d.UserID]
			a.FirstDay, a.LastDay = d.FirstDay, d.LastDay
			out[d.UserID] = a
		}
		var hours []struct {
			UserID   int64
			LastHour int64
		}
		if err := tx.Model(&UsageHourFact{}).
			Select("user_id, MAX(hour_ts) last_hour").
			Where("hour_ts >= ? AND hour_ts < ? AND user_id IN ? AND requests > 0", max(from, through-analysisRecentHourSpan), through, chunk).
			Group("user_id").Scan(&hours).Error; err != nil {
			return nil, err
		}
		for _, h := range hours {
			a := out[h.UserID]
			a.LastHour = h.LastHour
			if a.FirstDay == 0 {
				// Only unsealed hours (e.g. today) so far: first use is that day.
				a.FirstDay = usageFactDayStart(h.LastHour)
			}
			out[h.UserID] = a
		}
	}
	return out, nil
}

// combineAnalysisActivity merges members into one customer-level summary.
func combineAnalysisActivity(users map[int64]analysisUserActivity, ids []int64, from, through int64) analysisActivity {
	out := analysisActivity{Available: true, HistoryFromTs: usageFactDayStart(from), ThroughTs: through}
	var first, lastDay, lastHour int64
	for _, id := range ids {
		a, ok := users[id]
		if !ok {
			continue
		}
		if a.FirstDay > 0 && (first == 0 || a.FirstDay < first) {
			first = a.FirstDay
		}
		lastDay = max(lastDay, a.LastDay)
		lastHour = max(lastHour, a.LastHour)
	}
	if first == 0 && lastDay == 0 && lastHour == 0 {
		return out
	}
	out.Used = true
	out.FirstDayTs = first
	if lastHour > 0 && usageFactDayStart(lastHour) >= lastDay {
		out.LastActiveTs, out.Precision = lastHour, "hour"
	} else {
		out.LastActiveTs, out.Precision = lastDay, "day"
	}
	// The last covered day is the day containing through-1.
	lastCovered := usageFactDayStart(through - 1)
	if idle := (lastCovered - usageFactDayStart(out.LastActiveTs)) / 86400; idle > 0 {
		out.IdleDays = int(idle)
	}
	return out
}
