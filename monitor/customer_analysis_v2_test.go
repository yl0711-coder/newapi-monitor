package monitor

import (
	"context"
	"testing"
	"time"

	analysis "github.com/yl0711-coder/newapi-monitor/internal/customeranalysis"
	"gorm.io/gorm"
)

// The batched whole-day read must give exactly the per-window totals: same
// rows per day whether a day is read alone or inside a longer span.
func TestCustomerAnalysisWholeDayBatchEqualsPerDay(t *testing.T) {
	m, r, day := newCustomerAnalysisFixture(t)
	for i := int64(0); i < 10; i++ {
		d := day - i*86400
		if e := m.storeDB.Create(&UsageDailyFact{DateTs: d, UserID: 1, ModelName: "m", Requests: 10 + i, PromptTokens: 100 * i, CompletionTokens: 7, ConsumeQuota: 1000 * (i + 1), RefundQuota: i}).Error; e != nil {
			t.Fatal(e)
		}
	}
	// A day with no row at all is certified zero inside the published range.
	if e := m.storeDB.Where("date_ts = ?", day-3*86400).Delete(&UsageDailyFact{}).Error; e != nil {
		t.Fatal(e)
	}
	p, err := analysis.BuildPlan(analysis.Request{Date: "2026-11-25", Grain: "day", Baseline: "previous", Days: 7}, analysisNow(day+2*86400), day+86400)
	if err != nil {
		t.Fatal(err)
	}
	batched, err := r.readCoarse(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	for _, w := range p.Windows() {
		single, err := r.readCoarse(context.Background(), singleWindowAnalysisPlan("day", w))
		if err != nil {
			t.Fatal(err)
		}
		a, b := batched[w], single[w]
		if a.Available != b.Available || (a.Available && *a.Totals != *b.Totals) {
			t.Fatalf("window %+v batched=%+v single=%+v", w, a.Totals, b.Totals)
		}
	}
	if v := batched[analysis.Window{From: day - 3*86400, To: day - 2*86400}]; !v.Available || v.Totals.Requests != 0 {
		t.Fatalf("empty published day must be certified zero: %+v", v)
	}
}

func TestCustomerAnalysisActivityIdleDaysAndPrecision(t *testing.T) {
	day := time.Date(2026, 11, 25, 0, 0, 0, 0, usageCST).Unix()
	from, through := day-30*86400, day+10*3600
	users := map[int64]analysisUserActivity{
		1: {FirstDay: day - 20*86400, LastDay: day - 5*86400},
		2: {FirstDay: day - 10*86400, LastDay: day - 4*86400},
	}
	a := combineAnalysisActivity(users, []int64{1, 2}, from, through)
	if !a.Used || a.Precision != "day" || a.LastActiveTs != day-4*86400 || a.FirstDayTs != day-20*86400 || a.IdleDays != 4 {
		t.Fatalf("%+v", a)
	}
	users[2] = analysisUserActivity{FirstDay: day - 10*86400, LastDay: day - 4*86400, LastHour: day + 8*3600}
	a = combineAnalysisActivity(users, []int64{1, 2}, from, through)
	if a.Precision != "hour" || a.LastActiveTs != day+8*3600 || a.IdleDays != 0 {
		t.Fatalf("today's hour must win: %+v", a)
	}
	if a = combineAnalysisActivity(users, []int64{3}, from, through); a.Used || !a.Available || a.IdleDays != 0 {
		t.Fatalf("no history must read as not used: %+v", a)
	}
	// through exactly at midnight: the last covered day is yesterday.
	users = map[int64]analysisUserActivity{1: {FirstDay: day - 86400, LastDay: day - 86400}}
	if a = combineAnalysisActivity(users, []int64{1}, from, day); a.IdleDays != 0 {
		t.Fatalf("used on the last covered day: %+v", a)
	}
}

func TestCustomerAnalysisActivityReadsProofsAndRecentHours(t *testing.T) {
	m, _, day := newCustomerAnalysisFixture(t)
	for _, s := range []UsageFactMemberDayState{
		{UserID: 1, DateTs: day - 9*86400, Requests: 3, ContentHash: "x"},
		{UserID: 1, DateTs: day - 2*86400, Requests: 5, ContentHash: "x"},
		{UserID: 1, DateTs: day - 86400, Requests: 0, ContentHash: "x"},  // no usage
		{UserID: 2, DateTs: day - 3*86400, Requests: 9, ContentHash: ""}, // unsealed proof
	} {
		if e := m.storeDB.Create(&s).Error; e != nil {
			t.Fatal(e)
		}
	}
	if e := m.storeDB.Create(&UsageHourFact{HourTs: day + 3600, DayTs: day, UserID: 2, Requests: 1}).Error; e != nil {
		t.Fatal(e)
	}
	var got map[int64]analysisUserActivity
	err := m.storeDB.Transaction(func(tx *gorm.DB) error {
		var e error
		got, e = loadAnalysisActivity(tx, []int64{1, 2}, day-30*86400, day+5*3600)
		return e
	})
	if err != nil {
		t.Fatal(err)
	}
	if got[1].FirstDay != day-9*86400 || got[1].LastDay != day-2*86400 || got[1].LastHour != 0 {
		t.Fatalf("user1 %+v", got[1])
	}
	if got[2].LastDay != 0 || got[2].LastHour != day+3600 || got[2].FirstDay != day {
		t.Fatalf("user2 %+v", got[2])
	}
}

// More than one IN chunk of accounts must give the same per-customer totals,
// and the week period compares the 7 days ending on the date with the 7 before.
func TestCustomerAnalysisOverviewChunksAccountsAndWeekPeriod(t *testing.T) {
	m, _, day := newCustomerAnalysisFixture(t)
	m.usageFactsReadyFrom.Store(day - 60*86400)
	n := customerAnalysisIDChunk + 37
	tracked := make([]TrackedUser, 0, n)
	rows := make([]UsageDailyFact, 0, 2*n)
	for i := 1; i <= n; i++ {
		tracked = append(tracked, TrackedUser{UserID: int64(i), GroupID: int64(1 + i%2)})
		rows = append(rows, UsageDailyFact{DateTs: day - 2*86400, UserID: int64(i), Requests: 2, ConsumeQuota: 10}, UsageDailyFact{DateTs: day - 9*86400, UserID: int64(i), Requests: 1, ConsumeQuota: 5})
	}
	if e := m.storeDB.CreateInBatches(&rows, 200).Error; e != nil {
		t.Fatal(e)
	}
	p, err := analysis.BuildPlan(analysis.Request{Date: "2026-11-25", Grain: "week", Baseline: "previous"}, analysisNow(day+2*86400), day+86400)
	if err != nil {
		t.Fatal(err)
	}
	pair := p.Pairs[len(p.Pairs)-1]
	out, err := m.buildAnalysisOverview(context.Background(), pair, tracked, tracked, nil, day+86400)
	if err != nil {
		t.Fatal(err)
	}
	var cur, base int64
	for _, r := range out.Rows {
		if !r.Point.Current.Available || !r.Point.Baseline.Available {
			t.Fatalf("row unavailable %+v", r)
		}
		cur += r.Point.Current.Totals.Requests
		base += r.Point.Baseline.Totals.Requests
		if !r.Activity.Available || r.Activity.Used {
			t.Fatalf("no day proofs seeded: activity must read as not used %+v", r.Activity)
		}
	}
	if cur != int64(2*n) || base != int64(n) {
		t.Fatalf("chunked totals cur=%d base=%d want %d/%d", cur, base, 2*n, n)
	}
}

func TestCustomerAnalysisTokenDimensionAndSplit(t *testing.T) {
	members := []TrackedUser{{UserID: 1, Username: "alice"}, {UserID: 2, Username: "bob"}}
	rows := []analysisDimensionSource{
		{UserID: 1, ModelName: "m1", TokenID: 11, TokenName: "prod", Totals: analysis.Totals{Requests: 3, Tokens: 30}, InputTokens: 20, OutputTokens: 10},
		{UserID: 1, ModelName: "m2", TokenID: 11, TokenName: "prod", Totals: analysis.Totals{Requests: 1, Tokens: 5}, InputTokens: 4, OutputTokens: 1},
		{UserID: 2, ModelName: "m1", TokenID: 22, Totals: analysis.Totals{Requests: 2, Tokens: 8}, InputTokens: 6, OutputTokens: 2},
	}
	a, err := assembleAnalysisDimensions(members, nil, rows, true)
	if err != nil {
		t.Fatal(err)
	}
	if !a.Split || a.Input != 30 || a.Output != 13 || len(a.Rows["token"]) != 2 {
		t.Fatalf("%+v", a)
	}
	for _, r := range a.Rows["token"] {
		if (r.Key == "11" && (r.Requests != 4 || r.InputTokens != 24 || r.Label != "prod（alice）")) || (r.Key == "22" && r.Label != "令牌 #22（bob）") {
			t.Fatalf("token row %+v", r)
		}
	}
	minute, err := assembleAnalysisDimensions(members, nil, rows, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := minute.Rows["token"]; ok || minute.Split {
		t.Fatal("minute source must not expose token identity or split")
	}
	pair := analysis.Pair{}
	c := compareAnalysisDimensions(pair, a, a)
	if !c.TokenDimension || !c.SplitAvailable || c.SummarySplit == nil || c.SummarySplit.Input != 30 || len(c.Rows["token"]) != 2 || c.Rows["token"][0].Split == nil {
		t.Fatalf("hour/day comparison %+v", c)
	}
	c = compareAnalysisDimensions(pair, a, minute)
	if c.TokenDimension || c.SplitAvailable || len(c.Rows["token"]) != 0 || c.DimensionReason == "" {
		t.Fatalf("mixed with minute source must hide token dimension %+v", c)
	}
	missing := analysisBreakdowns{Rows: map[string][]analysisDimension{}}
	if c = compareAnalysisDimensions(pair, a, missing); !c.TokenDimension || c.BaselineSplit != nil {
		t.Fatalf("a missing baseline must not hide the dimension %+v", c)
	}
}

func analysisNow(ts int64) time.Time { return time.Unix(ts, 0) }

// Counting a sub-window from an already scanned span must equal reconciling
// that sub-window directly, for matched, mismatched and one-sided minutes.
func TestReportProjectionSpanReuseEqualsDirect(t *testing.T) {
	m, _, day := newCustomerAnalysisFixture(t)
	v := stabilityTrafficClassificationVersion
	put := func(ts int64, metricSuccess, userSuccess int64) {
		if metricSuccess >= 0 {
			if e := m.storeDB.Create(&MetricSample{BucketTs: ts, ChannelID: 1, ModelName: "m", Grp: "g", Success: metricSuccess, Tokens: 10, TrafficClassVersion: v}).Error; e != nil {
				t.Fatal(e)
			}
		}
		if userSuccess >= 0 {
			if e := m.storeDB.Create(&CapacityUserMinuteSample{BucketTs: ts, UserID: 1, ChannelID: 1, ModelName: "m", Grp: "g", Success: userSuccess, Tokens: 10, TrafficClassVersion: v}).Error; e != nil {
				t.Fatal(e)
			}
		}
	}
	for i := int64(0); i < 180; i++ {
		ts := day - 3600 + i*60
		switch {
		case i%37 == 5:
			put(ts, 3, 2) // request mismatch
		case i%53 == 7:
			put(ts, 1, -1) // user projection missing
		default:
			put(ts, 1, 1)
		}
	}
	windows := [][2]int64{{day - 3600, day + 2*3600}, {day - 3600, day}, {day, day + 3600}, {day + 600, day + 1800}, {day + 3600, day + 2*3600}, {day - 60, day + 60}}
	ctx := withReportProjectionCache(context.Background())
	for _, w := range windows {
		direct, err := capacityProjectionCoverage(context.Background(), m.storeDB, w[0], w[1])
		if err != nil {
			t.Fatal(err)
		}
		reused, err := capacityProjectionCoverage(ctx, m.storeDB, w[0], w[1])
		if err != nil {
			t.Fatal(err)
		}
		if direct != reused {
			t.Fatalf("window %v direct=%+v reused=%+v", w, direct, reused)
		}
	}
	if c := ctx.Value(reportProjectionCacheKey{}).(*reportProjectionCache); len(c.spans) != 1 {
		t.Fatalf("sub-windows must reuse the first scanned span, spans=%d", len(c.spans))
	}
	if r, _ := capacityProjectionCoverage(context.Background(), m.storeDB, day-3600, day+2*3600); r.RequestErrors == 0 || r.FRTErrors == 0 {
		t.Fatalf("fixture must contain both error kinds: %+v", r)
	}
}
