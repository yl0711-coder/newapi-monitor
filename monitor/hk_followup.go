package monitor

import (
	"context"
	"log/slog"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

// hkFollowUp is Hong Kong consumption per user and day index of the follow-up
// window. A customer is one person on both sites, matched by username, so a
// customer who moved to Hong Kong is not reported as gone.
type hkFollowUp struct {
	byName map[string]map[int]float64
	byID   map[int64]map[int]float64
	users  []HKTrackedUser // listed, under their current names
	note   string          // why the judgement may lack Hong Kong consumption
}

func (m *Monitor) readHKFollowUp(ctx context.Context, fromTs, toTs int64) hkFollowUp {
	var out hkFollowUp
	if m.hkUsageDB == "" {
		return out
	}
	err := m.loadHKFollowUp(ctx, fromTs, toTs, &out)
	if err != nil {
		slog.Warn("待跟进读取香港站用量失败，只按主站判断", "err", err)
		return hkFollowUp{note: "香港站用量暂时无法读取，以下只按主站消费判断"}
	}
	return out
}

func (m *Monitor) loadHKFollowUp(ctx context.Context, fromTs, toTs int64, out *hkFollowUp) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	db, store, err := openHKUsageReader(ctx, m.hkUsageDB)
	if err != nil {
		return err
	}
	defer db.Close()
	names, err := store.ReadNames(ctx, siteusage.HongKongSite, siteusage.NameUser)
	if err != nil {
		return err
	}
	report, err := store.ReadReport(ctx, siteusage.HongKongSite, fromTs, toTs, 0, usageTZOffsetSec)
	if err != nil {
		return err
	}
	sync, err := readHKSync(ctx, store, time.Now())
	if err != nil {
		return err
	}
	if sync.Level != "ok" {
		out.note = "香港站用量：" + sync.Message
	}
	if err := m.storeDB.WithContext(ctx).Where("active = ?", true).Order("added_at, user_id").Find(&out.users).Error; err != nil {
		return err
	}
	for i, u := range out.users {
		if name := names[u.UserID]; name != "" {
			out.users[i].Username = name
		}
	}
	out.byName, out.byID = map[string]map[int]float64{}, map[int64]map[int]float64{}
	firstDay := (fromTs + usageTZOffsetSec) / usageFactDaySeconds
	for _, d := range report.Days {
		day, usd := int(d.Day-firstDay), float64(d.Quota)/quotaPerUSD
		addDay(out.byID, d.UserID, day, usd)
		if name := names[d.UserID]; name != "" {
			addDay(out.byName, name, day, usd)
		}
	}
	return nil
}

func addDay[K comparable](to map[K]map[int]float64, key K, day int, usd float64) {
	if to[key] == nil {
		to[key] = map[int]float64{}
	}
	to[key][day] += usd
}

// merge adds the namesake's days to a main-site user's. It returns the days,
// the Hong Kong part of the window total, and the first day that counts:
// Hong Kong use from before the main account must not fall outside the total.
func (h hkFollowUp) merge(name string, days map[int]float64, from int) (map[int]float64, float64, int) {
	extra := h.byName[name]
	if len(extra) == 0 {
		return days, 0, from
	}
	both, sum := make(map[int]float64, len(days)+len(extra)), 0.0
	for d, v := range days {
		both[d] = v
	}
	for d, v := range extra {
		both[d] += v
		sum += v
	}
	return both, sum, firstUse(extra, from)
}

func firstUse(days map[int]float64, from int) int {
	for d, usd := range days {
		if usd > 0 {
			from = min(from, d)
		}
	}
	return from
}

type hkOnlyMember struct {
	FollowUpMember
	groupID int64
}

// onlyMembers judges listed users without a namesake on the main site. Their
// balance is not collected and follow-up logs are keyed by main-site id, so
// neither is used.
func (h hkFollowUp) onlyMembers(mainNames map[string]bool, dates []string, fromTs int64, st UsageSettings) []hkOnlyMember {
	var out []hkOnlyMember
	for _, u := range h.users {
		if u.Username != "" && mainNames[u.Username] {
			continue
		}
		mem, need := classifyMember(TrackedUser{UserID: u.UserID, Username: u.Username}, h.byID[u.UserID], nil, 0, dates, h.eligibleFrom(u, fromTs), st)
		if !need {
			continue
		}
		mem.Site, mem.HKSpend30USD = "hk", mem.Spend30USD
		out = append(out, hkOnlyMember{mem, u.GroupID})
	}
	return out
}

// eligibleFrom is the first day whose silence means something for a user known
// only at Hong Kong: the first use, or the day after being listed.
func (h hkFollowUp) eligibleFrom(u HKTrackedUser, fromTs int64) int {
	first := 0
	if u.AddedAt > fromTs {
		first = int((u.AddedAt-fromTs)/usageFactDaySeconds) + 1
	}
	return min(firstUse(h.byID[u.UserID], first), followUpWindowDays)
}
