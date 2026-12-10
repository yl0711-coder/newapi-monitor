package monitor

// logchain_test.go:客户排障链路的行为约束测试。
// 重点不是"字段能查出来",而是三件容易在后续改动中被悄悄破坏的事:
//  1. content 必须绕过 scrubContent(否则最有用的上游错误原文正好全空)
//  2. 时间跨度/limit 必须收敛,且收敛结果要回显
//  3. 渠道快照查不到时必须标 unresolved,不能留空字段冒充"没有上游域名"

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

// newLogChainCtx 造一个只带 query 的 gin.Context,用于解析层单测。
func newLogChainCtx(rawQuery string) *gin.Context {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("GET", "/logchain/requests?"+rawQuery, nil)
	c.Request.URL.RawQuery = rawQuery
	return c
}

// TestScrubContentWouldBlankUpstreamErrors 证明"绕过 scrubContent"这个决定不是多余的:
// new-api 的上游错误原文常含"渠道"二字,一旦过 scrubContent 就整段变空。
// 这个测试是给后续改动者的护栏——若有人把 logchain 的 content 接回 scrubContent,
// 排障功能会静默失效(有行、有时间、错误原文全空白),这里先把风险钉住。
func TestScrubContentWouldBlankUpstreamErrors(t *testing.T) {
	upstreamErr := "渠道 gpt-relay (#12) 返回错误：status_code=429 rate limit exceeded"
	if got := scrubContent(upstreamErr); got != "" {
		t.Fatalf("前提变了:scrubContent 不再清空含“渠道”的内容,got=%q", got)
	}
	// 反向确认:不含"渠道"的错误原文本来就不会被清空,所以问题只出在这一类上。
	plain := "status_code=500 upstream internal error"
	if got := scrubContent(plain); got != plain {
		t.Fatalf("scrubContent 误伤了不含“渠道”的内容:got=%q", got)
	}
}

func TestParseLogChainScopeClampsSpanAndLimit(t *testing.T) {
	now := time.Date(2026, 8, 19, 15, 30, 0, 0, cstLocation)

	// 带 error_only 是为了绕开「多日 + 无筛选」闸门（guardWideSpanWithoutFilter）。
	// 本用例测的是跨度与 limit 收敛，与那道闸门无关；不加筛选会先被 400 拦掉，
	// 根本走不到收敛逻辑。
	s, err := parseLogChainScope(newLogChainCtx("days=9999&limit=99999&error_only=true"), now)
	if err != nil {
		t.Fatalf("parseLogChainScope: %v", err)
	}
	if s.Limit != logChainMaxLimit {
		t.Errorf("limit 未收敛到上限: got=%d want=%d", s.Limit, logChainMaxLimit)
	}
	span := time.Unix(s.ToTs, 0).Sub(time.Unix(s.FromTs, 0))
	maxSpan := time.Duration(logChainMaxDays) * 24 * time.Hour
	if span > maxSpan {
		t.Errorf("时间跨度未收敛: got=%v max=%v", span, maxSpan)
	}
	// 默认应含"现在"这一秒,否则刚发生的请求查不到。
	if s.ToTs <= now.Unix() {
		t.Errorf("to_ts 未包含当前秒: to=%d now=%d", s.ToTs, now.Unix())
	}
}

func TestParseLogChainScopeRejectsContradictions(t *testing.T) {
	now := time.Date(2026, 8, 19, 12, 0, 0, 0, cstLocation)
	cases := []struct {
		name  string
		query string
	}{
		{"只给 from", "from=2026-08-01"},
		{"只给 to", "to=2026-08-05"},
		{"to 早于 from", "from=2026-08-10&to=2026-08-01"},
		{"日期格式错", "from=08/01/2026&to=2026-08-05"},
		{"error_only 与 type 冲突", "error_only=true&type=2"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseLogChainScope(newLogChainCtx(tc.query), now); err == nil {
				t.Fatal("期望报错,实际通过")
			}
		})
	}
	// error_only + type=5 不矛盾,应放行。
	if _, err := parseLogChainScope(newLogChainCtx("error_only=true&type=5"), now); err != nil {
		t.Fatalf("error_only=true&type=5 应放行: %v", err)
	}
}

func TestParseLogChainScopeStrictUserID(t *testing.T) {
	now := time.Date(2026, 8, 19, 12, 0, 0, 0, cstLocation)
	for _, query := range []string{
		"user_id=", "user_id=0", "user_id=-1", "user_id=abc",
		"user_id=9223372036854775808", "user_id=1&user_id=2",
	} {
		t.Run(query, func(t *testing.T) {
			_, err := parseLogChainScope(newLogChainCtx(query), now)
			if err == nil || !strings.Contains(err.Error(), "user_id") {
				t.Fatalf("非法 user_id 不得静默退化为未筛选: err=%v", err)
			}
		})
	}

	s, err := parseLogChainScope(newLogChainCtx("user_id=102&token_name=123456"), now)
	if err != nil {
		t.Fatalf("合法客户 ID 与纯数字令牌名应可同时使用: %v", err)
	}
	if s.UserID != 102 || s.TokenName != "123456" {
		t.Fatalf("筛选解析错误: user_id=%d token_name=%q", s.UserID, s.TokenName)
	}
	where, args := logChainWhere(s, nil)
	if !strings.Contains(where, "user_id = ? AND token_name LIKE ?") {
		t.Fatalf("同时填写时应按交集查询: %s", where)
	}
	if len(args) < 4 || args[2] != int64(102) || args[3] != "%123456%" {
		t.Fatalf("客户/令牌参数不正确: %#v", args)
	}
}

// TestParseLogChainScopeTokenIDEndpointStream 令牌 ID / 端点 / 流式三项筛选。
//
// 同样遵守“出现即必须合法”：静默忽略会让人以为按令牌、端点或流式筛过了，
// 实际拿到的是未筛结果，据此得出的结论会覆盖到不相关的请求上。
func TestParseLogChainScopeTokenIDEndpointStream(t *testing.T) {
	now := time.Date(2026, 9, 9, 12, 0, 0, 0, cstLocation)
	for _, tc := range []struct{ query, field string }{
		{"token_id=", "token_id"},
		{"token_id=abc", "token_id"},
		{"token_id=0", "token_id"},
		{"token_id=-1", "token_id"},
		{"token_id=1&token_id=2", "token_id"},
		{"endpoint=", "endpoint"},
		{"endpoint=%20", "endpoint"},
		{"endpoint=/a&endpoint=/b", "endpoint"},
		{"stream=", "stream"},
		{"stream=yes", "stream"},
		{"stream=1", "stream"},
		{"stream=true&stream=false", "stream"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			if _, err := parseLogChainScope(newLogChainCtx(tc.query), now); err == nil ||
				!strings.Contains(err.Error(), tc.field) {
				t.Fatalf("非法 %s 不得静默退化为未筛选: err=%v", tc.field, err)
			}
		})
	}

	s, err := parseLogChainScope(newLogChainCtx(
		"token_id=77&endpoint=%2Fv1%2Fchat%2Fcompletions&stream=true"), now)
	if err != nil {
		t.Fatalf("合法参数应放行: %v", err)
	}
	if s.TokenID != 77 || s.Endpoint != "/v1/chat/completions" || s.Stream != "true" {
		t.Fatalf("解析结果不正确: %#v", s)
	}
	where, args := logChainWhere(s, nil)
	if !strings.Contains(where, "token_id = ?") {
		t.Errorf("令牌 ID 条件未进入 SQL: %s", where)
	}
	if !strings.Contains(where, "$.request_path") {
		t.Errorf("端点必须读 other.request_path: %s", where)
	}
	if !strings.Contains(where, "COALESCE(is_stream,0) = 1") {
		t.Errorf("流式条件未进入 SQL: %s", where)
	}
	if !containsArg(args, "/v1/chat/completions") || !containsArg(args, int64(77)) {
		t.Errorf("筛选值必须参数化: %#v", args)
	}

	// 非流式必须把历史 NULL 当作非流式，否则这些行会整片漏掉。
	nonStream, err := parseLogChainScope(newLogChainCtx("stream=false"), now)
	if err != nil {
		t.Fatalf("stream=false 应放行: %v", err)
	}
	if w, _ := logChainWhere(nonStream, nil); !strings.Contains(w, "COALESCE(is_stream,0) = 0") {
		t.Errorf("非流式应把 NULL 视为非流式: %s", w)
	}

	// 端点/流式选择性太低且端点无索引，不能当作可收窄条件放行多日查询。
	if logChainHasNarrowingFilter(logChainScope{Endpoint: "/v1/chat/completions"}, nil) {
		t.Error("端点读 JSON 且无索引，不得算作可收窄筛选")
	}
	if logChainHasNarrowingFilter(logChainScope{Stream: "true"}, nil) {
		t.Error("流式只有两个取值，不得算作可收窄筛选")
	}
	if !logChainHasNarrowingFilter(logChainScope{TokenID: 77}, nil) {
		t.Error("token_id 是有索引的真实列，应算作可收窄筛选")
	}

	// 回显必须带上这三项，否则页面无法显示实际生效的筛选。
	echo := logChainScopeEcho(s)
	if echo["token_id"] != int64(77) || echo["endpoint"] != "/v1/chat/completions" || echo["stream"] != "true" {
		t.Fatalf("scope 回显缺少新增筛选: %#v", echo)
	}
}

func containsArg(args []any, want any) bool {
	for _, a := range args {
		if a == want {
			return true
		}
	}
	return false
}

// TestParseLogChainScopeStrictChannelTypeLimit 非法 channel_id / type / limit 必须拒绝。
//
// 静默忽略的后果不是“少一个筛选”，而是**查询范围被悄悄放大**：
// channel_id 落成 0 会返回全部渠道，type 落空会退回默认口径，
// limit 落回默认会让调用方以为自己拿到了指定条数。
// TestLogChainScopeEchoDisplaysInclusiveEnd 页面显示的结束时间必须是包含式的。
//
// SQL 上界排他是对的，但把它直接显示出来会变成「选到 10:15 却提示 10:16」、
// 「选到 23:59 却提示次日 00:00」，读的人会以为多查了一分钟。
// TestParseLogChainScopeAcceptsCrossDayMinuteRange 起止日期 + 起止分钟必须支持跨日。
//
// 客户报障常给“昨晚 22:40 到今早 09:15”这种跨零点窗口。以前只允许 from=to，
// 运维得拆成两天分别查、自己拼结果，跨零点那几分钟最容易漏。
func TestParseLogChainScopeAcceptsCrossDayMinuteRange(t *testing.T) {
	now := time.Date(2026, 9, 9, 12, 0, 0, 0, cstLocation)
	unix := func(text string) int64 {
		tm, err := time.ParseInLocation("2006-01-02 15:04:05", text, cstLocation)
		if err != nil {
			t.Fatal(err)
		}
		return tm.Unix()
	}

	s, err := parseLogChainScope(newLogChainCtx(
		"from=2026-09-07&to=2026-09-08&from_time=22%3A40&to_time=09%3A15&user_id=102"), now)
	if err != nil {
		t.Fatalf("跨日分钟范围应放行: %v", err)
	}
	if s.FromTs != unix("2026-09-07 22:40:00") || s.ToTs != unix("2026-09-08 09:16:00") {
		t.Fatalf("跨日范围错误: from=%d to=%d", s.FromTs, s.ToTs)
	}
	if s.FromTime != "22:40" || s.ToTime != "09:15" {
		t.Fatalf("规范化分钟未保留: from=%q to=%q", s.FromTime, s.ToTime)
	}
	echo := logChainScopeEcho(s)
	if echo["display_to"] != "2026-09-08 09:15:59" {
		t.Fatalf("跨日结束时间应按包含式显示: %v", echo["display_to"])
	}
	where, args := logChainWhere(s, nil)
	if !strings.Contains(where, "created_at >= ? AND created_at < ?") ||
		len(args) < 2 || args[0] != s.FromTs || args[1] != s.ToTs {
		t.Fatalf("SQL 未使用跨日范围: where=%s args=%#v", where, args)
	}

	// 单日仍与原行为一致。
	sameDay, err := parseLogChainScope(newLogChainCtx(
		"from=2026-09-08&to=2026-09-08&from_time=09%3A30&to_time=10%3A15"), now)
	if err != nil {
		t.Fatalf("单日分钟范围应继续可用: %v", err)
	}
	if sameDay.FromTs != unix("2026-09-08 09:30:00") || sameDay.ToTs != unix("2026-09-08 10:16:00") {
		t.Fatalf("单日范围回归: from=%d to=%d", sameDay.FromTs, sameDay.ToTs)
	}

	// 结束早于开始必须拒绝，不能静默查出空集让人以为“这段没问题”。
	for _, query := range []string{
		"from=2026-09-08&to=2026-09-07&from_time=00%3A00&to_time=23%3A59",
		"from=2026-09-08&to=2026-09-08&from_time=11%3A00&to_time=10%3A00",
	} {
		if _, err := parseLogChainScope(newLogChainCtx(query), now); err == nil {
			t.Errorf("非法跨日范围应拒绝: %s", query)
		}
	}

	// 跨日 + 分钟范围也不得突破跨度上限，且收窄必须回显。
	wide, err := parseLogChainScope(newLogChainCtx(
		"from=2026-06-01&to=2026-09-08&from_time=00%3A00&to_time=23%3A59&user_id=102"), now)
	if err != nil {
		t.Fatalf("超长跨日范围应收窄而非报错: %v", err)
	}
	if span := wide.ToTs - wide.FromTs; span > int64(logChainMaxDays)*86400 {
		t.Fatalf("跨日分钟范围突破跨度上限: span=%d", span)
	}
	if !wide.SpanCap.capped() {
		t.Fatal("跨度收窄必须回显，否则人会以为查了完整范围")
	}
}

func TestLogChainScopeEchoDisplaysInclusiveEnd(t *testing.T) {
	now := time.Date(2026, 9, 9, 12, 0, 0, 0, cstLocation)
	for _, tc := range []struct{ query, wantFrom, wantDisplayTo, wantSQLTo string }{
		{"from=2026-09-08&to=2026-09-08&from_time=10%3A00&to_time=10%3A15",
			"2026-09-08 10:00:00", "2026-09-08 10:15:59", "2026-09-08 10:16:00"},
		{"from=2026-09-08&to=2026-09-08&from_time=00%3A00&to_time=23%3A59",
			"2026-09-08 00:00:00", "2026-09-08 23:59:59", "2026-09-09 00:00:00"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			s, err := parseLogChainScope(newLogChainCtx(tc.query), now)
			if err != nil {
				t.Fatalf("parseLogChainScope: %v", err)
			}
			echo := logChainScopeEcho(s)
			if got := echo["from"]; got != tc.wantFrom {
				t.Errorf("from=%v want %v", got, tc.wantFrom)
			}
			if got := echo["display_to"]; got != tc.wantDisplayTo {
				t.Errorf("display_to=%v want %v（页面必须显示包含式结束时间）", got, tc.wantDisplayTo)
			}
			// SQL 边界不得被展示需求改写，否则查询范围会真的少一分钟。
			if got := echo["to"]; got != tc.wantSQLTo {
				t.Errorf("to=%v want %v（SQL 仍须使用排他上界）", got, tc.wantSQLTo)
			}
		})
	}

	js := string(logChainJS)
	if !strings.Contains(js, "lc.scopeEcho.display_to") {
		t.Error("前端未读 display_to：仍会显示排他上界")
	}
	if !strings.Contains(js, "含结束秒") {
		t.Error("前端未说明结束时间为包含式")
	}
}

func TestParseLogChainScopeStrictChannelTypeLimit(t *testing.T) {
	now := time.Date(2026, 9, 9, 12, 0, 0, 0, cstLocation)
	for _, tc := range []struct{ query, field string }{
		{"channel_id=", "channel_id"},
		{"channel_id=abc", "channel_id"},
		{"channel_id=0", "channel_id"},
		{"channel_id=-1", "channel_id"},
		{"channel_id=1&channel_id=2", "channel_id"},
		{"type=", "type"},
		{"type=abc", "type"},
		{"type=0", "type"},
		{"type=7", "type"},
		{"type=2&type=5", "type"},
		{"limit=", "limit"},
		{"limit=abc", "limit"},
		{"limit=0", "limit"},
		{"limit=-1", "limit"},
		{"limit=50&limit=100", "limit"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			_, err := parseLogChainScope(newLogChainCtx(tc.query), now)
			if err == nil || !strings.Contains(err.Error(), tc.field) {
				t.Fatalf("非法 %s 不得静默扩大查询范围: err=%v", tc.field, err)
			}
		})
	}

	// 合法值仍必须生效，且 limit 超上限继续按既有契约收敛而不是报错。
	s, err := parseLogChainScope(newLogChainCtx("channel_id=52&type=2&limit=99999"), now)
	if err != nil {
		t.Fatalf("合法参数应放行: %v", err)
	}
	if s.ChannelID != 52 || s.LogType != 2 || s.Limit != logChainMaxLimit {
		t.Fatalf("合法参数解析错误: %#v", s)
	}
	where, _ := logChainWhere(s, nil)
	if !strings.Contains(where, "channel_id = ?") {
		t.Fatalf("渠道条件未进入 SQL: %s", where)
	}
}

func TestParseLogChainScopeStrictUsername(t *testing.T) {
	now := time.Date(2026, 9, 9, 12, 0, 0, 0, cstLocation)
	for _, query := range []string{"username=", "username=%20%20", "username=alice&username=bob"} {
		if _, err := parseLogChainScope(newLogChainCtx(query), now); err == nil || !strings.Contains(err.Error(), "username") {
			t.Errorf("非法 username 不得静默退化为未筛选: query=%q err=%v", query, err)
		}
	}
	s, err := parseLogChainScope(newLogChainCtx("username=%E5%AE%A2%E6%88%B7%E7%94%B2&user_id=102&token_name=prod"), now)
	if err != nil {
		t.Fatalf("Unicode 客户名与其它条件应可取交集: %v", err)
	}
	if s.Username != "客户甲" || s.UserID != 102 || s.TokenName != "prod" {
		t.Fatalf("客户名筛选解析错误: %#v", s)
	}
	where, args := logChainWhere(s, nil)
	if !strings.Contains(where, "user_id = ? AND username = ? AND token_name LIKE ?") {
		t.Fatalf("客户 ID / 客户名 / 令牌应按交集查询: %s", where)
	}
	if len(args) < 5 || args[2] != int64(102) || args[3] != "客户甲" || args[4] != "%prod%" {
		t.Fatalf("客户名交集参数不正确: %#v", args)
	}
	if got := logChainScopeEcho(s)["username"]; got != "客户甲" {
		t.Fatalf("scope 未回显客户名: %#v", got)
	}
}

func TestLogChainScopeFocusedModeUsesActualFilters(t *testing.T) {
	base := logChainScope{Anomaly: anomalyErrAnom, FromTime: "00:00", ToTime: "23:59"}
	if logChainScopeIsFocused(base) {
		t.Fatal("默认整日错误+异常不得误判为聚焦筛选")
	}
	withoutProblemScope := base
	withoutProblemScope.Anomaly = ""
	if logChainScopeIsFocused(withoutProblemScope) {
		t.Fatal("兼容旧调用的空问题范围不得误判为聚焦筛选")
	}

	cases := []struct {
		name string
		edit func(*logChainScope)
	}{
		{"渠道", func(s *logChainScope) { s.ChannelID = 12 }},
		{"上游域名", func(s *logChainScope) { s.Domain = "up.example" }},
		{"客户", func(s *logChainScope) { s.UserID = 7 }},
		{"客户名", func(s *logChainScope) { s.Username = "客户甲" }},
		{"模型", func(s *logChainScope) { s.Model = "gpt-test" }},
		{"分组", func(s *logChainScope) { s.Group = "default" }},
		{"令牌", func(s *logChainScope) { s.TokenName = "prod" }},
		{"Request ID", func(s *logChainScope) { s.RequestID = "req-1" }},
		{"关键词", func(s *logChainScope) { s.Keyword = "timeout" }},
		{"仅错误范围", func(s *logChainScope) { s.Anomaly = ""; s.ErrorOnly = true }},
		{"单独异常范围", func(s *logChainScope) { s.Anomaly = anomalyStream }},
		{"显式类型", func(s *logChainScope) { s.LogType = 5 }},
		{"分钟范围", func(s *logChainScope) { s.FromTime = "09:30"; s.ToTime = "10:15" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := base
			tc.edit(&s)
			if !logChainScopeIsFocused(s) {
				t.Fatalf("%s 生效后应进入筛选原因模式: %#v", tc.name, s)
			}
		})
	}

	// 日期、排序和分页仅改变窗口/顺序，不是业务筛选条件。
	windowOnly := base
	windowOnly.FromTs, windowOnly.ToTs = 1, 999999
	windowOnly.Asc = true
	windowOnly.BeforeTs, windowOnly.BeforeID = 123, 456
	if logChainScopeIsFocused(windowOnly) {
		t.Fatal("日期、排序或分页本身不得切换为筛选原因模式")
	}
}

func TestLogChainScopeFocusedModeMatchesStabilityPreset(t *testing.T) {
	s := logChainScope{ChannelID: 52, Anomaly: anomalyErrAnom, Limit: 100}
	br := computeLogChainBlastRadiusForScope(focusedReasonRows(6, 2), s, true)
	if br.Mode != logChainRadiusModeFocused || br.ReasonShape != reasonShapeDominant {
		t.Fatalf("稳定性跳转的 channel_id + err_anom 必须进入原因模式: %+v", br)
	}
	if br.Shape != "" || !br.PageHasMore {
		t.Fatalf("原因模式不得套通用 shape，且须保留 has_more: %+v", br)
	}
}

func TestParseLogChainScopeMinuteRange(t *testing.T) {
	now := time.Date(2026, 9, 9, 12, 0, 0, 0, cstLocation)
	parse := func(t *testing.T, query string) logChainScope {
		t.Helper()
		s, err := parseLogChainScope(newLogChainCtx(query), now)
		if err != nil {
			t.Fatalf("parseLogChainScope: %v", err)
		}
		return s
	}
	unix := func(text string) int64 {
		tm, err := time.ParseInLocation("2006-01-02 15:04:05", text, cstLocation)
		if err != nil {
			t.Fatal(err)
		}
		return tm.Unix()
	}

	t.Run("普通范围包含结束分钟", func(t *testing.T) {
		s := parse(t, "from=2026-09-08&to=2026-09-08&from_time=09%3A30&to_time=10%3A15")
		if s.FromTs != unix("2026-09-08 09:30:00") || s.ToTs != unix("2026-09-08 10:16:00") {
			t.Fatalf("分钟范围错误: from=%d to=%d", s.FromTs, s.ToTs)
		}
		if s.FromTime != "09:30" || s.ToTime != "10:15" {
			t.Fatalf("规范化时间未保留: from=%q to=%q", s.FromTime, s.ToTime)
		}
		where, args := logChainWhere(s, nil)
		if !strings.Contains(where, "created_at >= ? AND created_at < ?") ||
			len(args) < 2 || args[0] != s.FromTs || args[1] != s.ToTs {
			t.Fatalf("SQL 未使用收敛后的时间范围: where=%s args=%#v", where, args)
		}
		echo := logChainScopeEcho(s)
		if echo["from_time"] != "09:30" || echo["to_time"] != "10:15" {
			t.Fatalf("scope 未回显分钟范围: %#v", echo)
		}
	})

	t.Run("同一分钟", func(t *testing.T) {
		s := parse(t, "from=2026-09-08&to=2026-09-08&from_time=09%3A30&to_time=09%3A30")
		if s.ToTs-s.FromTs != 60 {
			t.Fatalf("同一分钟应覆盖完整 60 秒: %d", s.ToTs-s.FromTs)
		}
	})

	t.Run("全天与旧单日等价", func(t *testing.T) {
		old := parse(t, "from=2026-09-08&to=2026-09-08")
		minute := parse(t, "from=2026-09-08&to=2026-09-08&from_time=00%3A00&to_time=23%3A59")
		if old.FromTs != minute.FromTs || old.ToTs != minute.ToTs {
			t.Fatalf("全天分钟范围应与旧单日一致: old=%d..%d minute=%d..%d",
				old.FromTs, old.ToTs, minute.FromTs, minute.ToTs)
		}
		oldEcho := logChainScopeEcho(old)
		if _, ok := oldEcho["from_time"]; ok {
			t.Fatalf("旧调用未传分钟参数时不得新增虚假回显: %#v", oldEcho)
		}
	})
}

func TestParseLogChainScopeRejectsInvalidMinuteRange(t *testing.T) {
	now := time.Date(2026, 9, 9, 12, 0, 0, 0, cstLocation)
	cases := []string{
		"from=2026-09-08&to=2026-09-08&from_time=09%3A30",
		"from=2026-09-08&to=2026-09-08&to_time=10%3A15",
		"from_time=09%3A30&to_time=10%3A15",
		// 跨日范围本身已被允许（见 TestParseLogChainScopeAcceptsCrossDayMinuteRange），
		// 但结束早于开始仍必须拒绝，无论是否跨日。
		"from=2026-09-08&to=2026-09-07&from_time=09%3A30&to_time=10%3A15",
		"from=2026-09-08&to=2026-09-08&from_time=10%3A16&to_time=10%3A15",
		"from=2026-09-08&to=2026-09-08&from_time=9%3A30&to_time=10%3A15",
		"from=2026-09-08&to=2026-09-08&from_time=09%3A30%3A00&to_time=10%3A15",
		"from=2026-09-08&to=2026-09-08&from_time=24%3A00&to_time=10%3A15",
		"from=2026-09-08&to=2026-09-08&from_time=09%3A60&to_time=10%3A15",
		"from=2026-09-08&to=2026-09-08&from_time=%2009%3A30&to_time=10%3A15",
		"from=2026-09-08&to=2026-09-08&from_time=09%3A30&from_time=09%3A31&to_time=10%3A15",
		"from=2026-09-08&to=2026-09-08&from_time=09%3A30&to_time=10%3A15&to_time=10%3A16",
	}
	for _, query := range cases {
		t.Run(query, func(t *testing.T) {
			_, err := parseLogChainScope(newLogChainCtx(query), now)
			if err == nil {
				t.Fatal("非法分钟范围不得静默退化为全天查询")
			}
			if !strings.Contains(err.Error(), "time") && !strings.Contains(err.Error(), "分钟范围") {
				t.Fatalf("错误应明确指出时间范围问题: %v", err)
			}
		})
	}
}

func TestParseLogChainScopeExplicitRangeTruncatesFromHead(t *testing.T) {
	now := time.Date(2026, 8, 19, 12, 0, 0, 0, cstLocation)
	// 跨度 200 天,应被截成最近 logChainMaxDays 天(保留 to 端,砍 from 端)。
	// error_only 用于绕开「多日 + 无筛选」闸门，与本用例要测的截断无关。
	s, err := parseLogChainScope(newLogChainCtx("from=2026-01-01&to=2026-07-19&error_only=true"), now)
	if err != nil {
		t.Fatalf("parseLogChainScope: %v", err)
	}
	span := time.Unix(s.ToTs, 0).Sub(time.Unix(s.FromTs, 0))
	if span > time.Duration(logChainMaxDays)*24*time.Hour {
		t.Fatalf("显式区间未截断: span=%v", span)
	}
	wantTo := time.Date(2026, 7, 20, 0, 0, 0, 0, cstLocation).Unix() // to 当天整日纳入
	if s.ToTs != wantTo {
		t.Errorf("截断应保留 to 端: got=%d want=%d", s.ToTs, wantTo)
	}
}

// ═══════════ 关键词限定错误行（验收报告 P2-02）═══════════
//
// 背景与生产实测（2026-08-26，nexus_ro 只读隧道，应用同形 SQL）：
//
//	type=5        31 天  5.0s  过
//	type IN (2,5)  3 天  9.6s  ★ 跑满 8s 预算被掐断
//
// 成本不由跨度决定，由「需要读 content 的行数」决定：同一 3 天窗口内
// type=2 有 105,414 行而其中 90,458 行 content 为空（最长 31 字符），
// type=5 只有 883 行但全部有内容。为搜 883 行却要扫 105,414 行。
//
// 所以解法是限定 type=5，而**限定必须显式告知**是它的前提：
// 静默收窄口径会让人以为"消费行里没有匹配的"，而实际是压根没查。

// TestParseLogChainScopeKeywordForcesErrorScope 带关键词时口径必须被限定到错误行。
func TestParseLogChainScopeKeywordForcesErrorScope(t *testing.T) {
	now := time.Date(2026, 8, 19, 15, 30, 0, 0, cstLocation)

	s, err := parseLogChainScope(newLogChainCtx("days=31&keyword=timeout"), now)
	if err != nil {
		t.Fatalf("parseLogChainScope: %v", err)
	}
	if !s.ErrorOnly {
		t.Error("带关键词未限定错误行：默认口径含消费行，实测 3 天就跑满 8s 预算")
	}
	// ★ 必须记下收窄事实，否则无法告知 ★
	if !s.KeywordScopedToErrors {
		t.Error("未记录口径收窄：静默收窄会让人以为「消费行里没有匹配的」")
	}
	// 口径限定后跨度不再需要额外收窄——31 天在 type=5 上只要 5.0s。
	span := time.Unix(s.ToTs, 0).Sub(time.Unix(s.FromTs, 0))
	if span < 30*24*time.Hour {
		t.Errorf("限定口径后跨度不应再被砍: got=%v", span)
	}
	if s.SpanCap.capped() {
		t.Errorf("31 天等于硬上限，不该有跨度收窄: %v", s.SpanCap.Reasons)
	}
	// SQL 层必须真的落到 type = 5，只置 scope 字段不算修好。
	where, _ := logChainWhere(s, nil)
	if !strings.Contains(where, "type = 5") {
		t.Errorf("WHERE 未限定 type = 5: %s", where)
	}
	if strings.Contains(where, "type IN (2,5)") {
		t.Errorf("WHERE 仍是默认口径，消费行会被扫: %s", where)
	}
}

// TestParseLogChainScopeKeywordNoDoubleNoticeWhenErrorOnly 用户已勾「只看错误」时，
// 不再重复告知口径被限定——他自己选的，再说一遍是噪声。
func TestParseLogChainScopeKeywordNoDoubleNoticeWhenErrorOnly(t *testing.T) {
	now := time.Date(2026, 8, 19, 15, 30, 0, 0, cstLocation)

	for _, q := range []string{"keyword=timeout&error_only=true", "keyword=timeout&type=5"} {
		s, err := parseLogChainScope(newLogChainCtx(q), now)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if !s.ErrorOnly {
			t.Errorf("%s: 应为错误口径", q)
		}
		if s.KeywordScopedToErrors {
			t.Errorf("%s: 用户已自选错误口径，不应再告知被收窄", q)
		}
	}
}

// TestParseLogChainScopeKeywordRejectsConflicts 关键词与非错误口径同传必须显式拒绝。
//
// 为什么拒绝而不是静默改：用户显式传了 type=2 却查到 type=5，
// 属于"页面答的不是我问的"。本文件既有做法一致（见 anomaly 与 error_only 的三类冲突）。
func TestParseLogChainScopeKeywordRejectsConflicts(t *testing.T) {
	now := time.Date(2026, 8, 19, 15, 30, 0, 0, cstLocation)
	cases := []struct {
		name  string
		query string
	}{
		{"关键词 + type=2（消费行）", "keyword=timeout&type=2"},
		{"关键词 + type=1（充值）", "keyword=timeout&type=1"},
		{"关键词 + anomaly=stream", "keyword=timeout&anomaly=stream"},
		{"关键词 + anomaly=all", "keyword=timeout&anomaly=all"},
		// err_anom 跨 type，但它的 type=2 那半同样 content 为空，
		// 能匹配的只有 type=5 那部分——等于关键词自己就能给的结果。
		{"关键词 + anomaly=err_anom", "keyword=timeout&anomaly=err_anom"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseLogChainScope(newLogChainCtx(tc.query), now)
			if err == nil {
				t.Fatal("矛盾组合必须显式拒绝，不能静默改口径")
			}
			// 报错必须说清冲突双方，否则人不知道该改哪个。
			if !strings.Contains(err.Error(), "keyword") {
				t.Errorf("报错未提 keyword: %v", err)
			}
		})
	}
}

// TestParseLogChainScopeExplicitRangeCapReportsUserOriginalAsk 显式区间被砍时，
// 报给用户的原始天数必须是**他真正要的**，不是收窄后的结果。
//
// 查 238 天只回来 31 天的数据，若只说"已收窄"或干脆不说，
// 人会以为那 207 天真的没有请求。
//
// ★ RequestedDays 用「首次收窄时写入、之后不改写」的语义 ★
// 目前只有一条跨度上限，看不出差别；但将来若再加一条收窄规则，
// 后一条改写 RequestedDays 就会让页面显示"31 天收窄至 N 天"——
// 而用户根本没要过 31 天。noteSpanCap 的首写不改写因此不是多余的。
func TestParseLogChainScopeExplicitRangeCapReportsUserOriginalAsk(t *testing.T) {
	now := time.Date(2026, 8, 26, 12, 0, 0, 0, cstLocation)

	// error_only 用于绕开「多日 + 无筛选」闸门，与本用例要测的原始天数回显无关。
	s, err := parseLogChainScope(
		newLogChainCtx("from=2026-01-01&to=2026-08-26&error_only=true"), now)
	if err != nil {
		t.Fatalf("parseLogChainScope: %v", err)
	}
	// 2026-01-01 ~ 2026-08-27（to 当天整日纳入）= 238 天。
	if s.SpanCap.RequestedDays != 238 {
		t.Errorf("原始天数应是用户真正要的 238 天: got=%d", s.SpanCap.RequestedDays)
	}
	if len(s.SpanCap.Reasons) != 1 {
		t.Fatalf("应记录一条收窄原因: %v", s.SpanCap.Reasons)
	}
	if !strings.Contains(s.SpanCap.Reasons[0], strconv.Itoa(logChainMaxDays)) {
		t.Errorf("原因应指明跨度硬上限: %s", s.SpanCap.Reasons[0])
	}
	span := time.Unix(s.ToTs, 0).Sub(time.Unix(s.FromTs, 0))
	if span > time.Duration(logChainMaxDays)*24*time.Hour {
		t.Errorf("跨度应受硬上限约束: got=%v", span)
	}
}

// TestNoteSpanCapKeepsFirstRequested noteSpanCap 的首写不改写语义。
// 直接测方法：目前只有一条收窄规则，走不到叠加路径，但语义必须成立。
func TestNoteSpanCapKeepsFirstRequested(t *testing.T) {
	var sc logChainSpanCap
	sc.noteSpanCap(238, "第一条")
	sc.noteSpanCap(31, "第二条")

	if sc.RequestedDays != 238 {
		t.Errorf("首次写入的原始天数被改写: got=%d want=238", sc.RequestedDays)
	}
	if len(sc.Reasons) != 2 {
		t.Errorf("原因应累积: %v", sc.Reasons)
	}
}

// TestParseLogChainScopeMaxDaysCapIsReported 不带关键词时，31 天硬上限本身也必须回显。
//
// 这是补 P2-02 时发现的既有缺口：该收窄一直存在但从不告知，
// 查 90 天只回来 31 天的数据，人会以为那 59 天真的没有请求。
func TestParseLogChainScopeMaxDaysCapIsReported(t *testing.T) {
	now := time.Date(2026, 8, 26, 12, 0, 0, 0, cstLocation)

	// error_only 用于绕开「多日 + 无筛选」闸门，与本用例要测的硬上限回显无关。
	s, err := parseLogChainScope(newLogChainCtx("days=90&error_only=true"), now)
	if err != nil {
		t.Fatalf("parseLogChainScope: %v", err)
	}
	if !s.SpanCap.capped() {
		t.Fatal("31 天硬上限未回显：查 90 天只回来 31 天，人会以为那 59 天没有请求")
	}
	if s.SpanCap.RequestedDays != 90 {
		t.Errorf("原始天数应为 90: got=%d", s.SpanCap.RequestedDays)
	}
	if len(s.SpanCap.Reasons) != 1 {
		t.Errorf("无关键词只应有一条收窄原因: %v", s.SpanCap.Reasons)
	}
}

// TestParseLogChainScopeNoKeywordKeepsDefaultScope 没有关键词时口径与跨度都不受影响。
//
// ★ 这条是本组里最要紧的一条 ★
// 限定只针对关键词。渠道、模型、客户、request_id 都能收窄到索引上，
// 默认口径下跨 31 天也不会跑满预算（实测 type IN (2,5) 不带 LIKE 时 1.4s）。
// 若把限定误加到全部查询上，就是**削弱既有功能**——排障默认必须能同时看到
// 消费行与错误行，那正是这个接口不建在事实表上的原因。
func TestParseLogChainScopeNoKeywordKeepsDefaultScope(t *testing.T) {
	now := time.Date(2026, 8, 19, 15, 30, 0, 0, cstLocation)

	s, err := parseLogChainScope(newLogChainCtx("days=31&channel_id=52"), now)
	if err != nil {
		t.Fatalf("parseLogChainScope: %v", err)
	}
	span := time.Unix(s.ToTs, 0).Sub(time.Unix(s.FromTs, 0))
	// 31 天窗口从当天 00:00 起算，含"现在"这一秒，故略超 30×24h。
	if span < 30*24*time.Hour {
		t.Errorf("无关键词的跨度被误收窄: got=%v，应保持 %d 天量级",
			span, logChainMaxDays)
	}
	// days=31 恰好等于硬上限，未触发收窄，故不应有任何收窄标记。
	if s.SpanCap.capped() {
		t.Errorf("31 天恰好等于上限，不应标记收窄: %v", s.SpanCap.Reasons)
	}
	// 口径必须保持默认（同时含消费行与错误行），不得被误限定。
	if s.ErrorOnly || s.KeywordScopedToErrors {
		t.Errorf("无关键词不应限定错误口径: ErrorOnly=%v scoped=%v",
			s.ErrorOnly, s.KeywordScopedToErrors)
	}
	where, _ := logChainWhere(s, nil)
	if !strings.Contains(where, "type IN (2,5)") {
		t.Errorf("无关键词应保持默认口径 type IN (2,5): %s", where)
	}
}

// TestLogChainScopeEchoReportsSpanCap 跨度收窄必须出现在回显里，且前端要读得到。
//
// 后端收窄了但不告知，等于让人拿着一个更小的范围当成他要的范围——
// 与「缺失绝不显示为零」同一条原则。
func TestLogChainScopeEchoReportsSpanCap(t *testing.T) {
	s := logChainScope{Limit: 50,
		FromTs:  1_800_000_000 - int64(logChainMaxDays)*86400,
		ToTs:    1_800_000_000,
		SpanCap: logChainSpanCap{RequestedDays: 238, Reasons: []string{"单次查询跨度上限 31 天（防全表扫）"}},
	}

	echo := logChainScopeEcho(s)
	cap, ok := echo["span_capped"].(gin.H)
	if !ok {
		t.Fatalf("回显缺 span_capped: %+v", echo)
	}
	if cap["requested_days"] != 238 {
		t.Errorf("requested_days 应为用户原始诉求 238: got=%v", cap["requested_days"])
	}
	// ★ effective_days 必须由 from/to 算出，不能套用常量 ★
	// 将来若再加一条收窄规则，最终跨度由后一条决定；写死常量就会报错数。
	if cap["effective_days"] != logChainMaxDays {
		t.Errorf("effective_days 应由 from/to 算出为 %d: got=%v",
			logChainMaxDays, cap["effective_days"])
	}
	if reasons, ok := cap["reasons"].([]string); !ok || len(reasons) != 1 {
		t.Fatalf("原因必须回显: %v", cap["reasons"])
	}

	// 未收窄时不得出现该键，否则前端会画出一条假警告。
	plain := logChainScopeEcho(logChainScope{FromTs: 1000, ToTs: 2000, Limit: 50})
	if _, exists := plain["span_capped"]; exists {
		t.Error("未收窄却回显了 span_capped：页面会显示假警告")
	}

	// 前端必须读这些键并给出绕过办法。
	js := string(logChainJS)
	for _, want := range []string{"span_capped", "requested_days", "effective_days", "reasons"} {
		if !strings.Contains(js, want) {
			t.Errorf("前端未读 %q：收窄对用户不可见", want)
		}
	}
}

// TestLogChainScopeEchoReportsKeywordErrorScope 口径限定必须回显，且前端要显示。
//
// 静默把口径改小，人会以为"消费行里没有匹配的"，而实际是压根没查那一部分。
func TestLogChainScopeEchoReportsKeywordErrorScope(t *testing.T) {
	s := logChainScope{Keyword: "kw", ErrorOnly: true, KeywordScopedToErrors: true,
		FromTs: 1000, ToTs: 2000, Limit: 50}

	got, ok := logChainScopeEcho(s)["keyword_scoped_to_errors"].(gin.H)
	if !ok {
		t.Fatalf("回显缺 keyword_scoped_to_errors")
	}
	// 必须带原因：只说"已限定"，人无法判断该不该接受这个限定。
	if r, _ := got["reason"].(string); r == "" {
		t.Error("回显缺原因说明")
	}

	// 用户自己勾了错误口径时不该出现该键，否则是重复告知。
	plain := logChainScopeEcho(logChainScope{Keyword: "kw", ErrorOnly: true,
		FromTs: 1000, ToTs: 2000, Limit: 50})
	if _, exists := plain["keyword_scoped_to_errors"]; exists {
		t.Error("用户自选错误口径时不应回显被限定")
	}

	js := string(logChainJS)
	if !strings.Contains(js, "keyword_scoped_to_errors") {
		t.Error("前端未读 keyword_scoped_to_errors：口径收窄对用户不可见")
	}
	if !strings.Contains(js, "消费行未纳入") {
		t.Error("前端未说明消费行未被搜索")
	}
}

// TestLogChainScopeEchoEffectiveDaysNotHardcoded 只触发 31 天硬上限时，
// effective_days 必须是 31，不能是关键词上限 3。
//
// 单独一条：上一个用例是叠加场景，若 effective_days 被写死成
// 某个别的常量，只断言最终值的用例可能照样过，而这个会红。
func TestLogChainScopeEchoEffectiveDaysNotHardcoded(t *testing.T) {
	s := logChainScope{Limit: 50,
		FromTs:  1_800_000_000 - int64(logChainMaxDays)*86400,
		ToTs:    1_800_000_000,
		SpanCap: logChainSpanCap{RequestedDays: 90, Reasons: []string{"单次查询跨度上限 31 天"}},
	}

	cap, ok := logChainScopeEcho(s)["span_capped"].(gin.H)
	if !ok {
		t.Fatal("回显缺 span_capped")
	}
	if cap["effective_days"] != logChainMaxDays {
		t.Errorf("只触发硬上限时 effective_days 应为 %d，疑似写死了关键词上限: got=%v",
			logChainMaxDays, cap["effective_days"])
	}
}

// ═══════════ 多日 + 无筛选的止损闸门（开发说明书 18.7）═══════════
//
// 生产实测：默认口径不加筛选时 days=1/2 过（1.8s / 1.1s），
// days=3/7/14/31 全部 HTTP 500（8.4s 跑满预算）。根因是缺 FORCE INDEX，
// 那是下一轮的独立设计；本闸门只把 8.4 秒的超时变成立刻返回的 400。

// ═══════════ FROM 子句的索引选择（开发说明书 18.7）═══════════
//
// 生产实测：优化器在带筛选时选得比强制更好（channel_id→ref/idx_logs_channel_id 等
// 精准等值索引），无条件强制会把 5 种现在好用的查法弄成超时。
// 它只在「完全无筛选」这一格判错（翻成 ALL/none 全表扫，LIMIT 无法短路）。

// TestLogChainSourceClauseForcesIndexOnlyWithoutFilter 强制索引只在完全无筛选时加。
//
// ★ 本组最要紧的一条 ★
// 带筛选却强制，会把实测 2.6~7.9 秒能出结果的查法变成 9.4 秒超时——
// 那是「新增功能妨碍既有功能」的教科书情形。
func TestLogChainSourceClauseForcesIndexOnlyWithoutFilter(t *testing.T) {
	base := logChainScope{FromTs: 100, ToTs: 200, Limit: 50}

	// 无筛选：必须强制。这一格生产上是确定性失败的。
	if got := mysqlLogChainSourceClause(base, nil); !strings.Contains(got, "FORCE INDEX (idx_created_at_id_rc26)") {
		t.Errorf("无筛选应强制 (created_at,id) 索引，否则要读完整个窗口再排序、LIMIT 无法短路: %s", got)
	}

	// 任一筛选条件都必须让优化器自选。每种单独测——漏一个就会在生产上
	// 把那一类查法弄成超时，而单元测试不碰真实数据、发现不了。
	cases := []struct {
		name  string
		mut   func(*logChainScope)
		chans []int64
	}{
		{"error_only+user", func(s *logChainScope) { s.ErrorOnly = true; s.UserID = 130 }, nil},
		{"type", func(s *logChainScope) { s.LogType = 2 }, nil},
		{"anomaly", func(s *logChainScope) { s.Anomaly = anomalyAll }, nil},
		{"keyword", func(s *logChainScope) { s.Keyword = "kw" }, nil},
		{"user_id", func(s *logChainScope) { s.UserID = 130 }, nil},
		{"username", func(s *logChainScope) { s.Username = "客户甲" }, nil},
		{"channel_id", func(s *logChainScope) { s.ChannelID = 32 }, nil},
		{"domain", func(s *logChainScope) { s.Domain = "example.com" }, nil},
		{"model", func(s *logChainScope) { s.Model = "gpt-4o" }, nil},
		{"group", func(s *logChainScope) { s.Group = "default" }, nil},
		{"request_id", func(s *logChainScope) { s.RequestID = "rid" }, nil},
		{"域名反查出的渠道列表", func(s *logChainScope) {}, []int64{1, 2}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := base
			tc.mut(&s)
			got := mysqlLogChainSourceClause(s, tc.chans)
			if strings.Contains(got, "FORCE INDEX") {
				t.Errorf("带 %s 应让优化器自选（实测它选得更好），强制会导致超时: %s", tc.name, got)
			}
		})
	}

	// 只限定稀有类型（错误、充值等）时强制 (created_at,type)：只读该类型的行。
	for _, mut := range []func(*logChainScope){
		func(s *logChainScope) { s.ErrorOnly = true },
		func(s *logChainScope) { s.ErrorOnly = true; s.Keyword = "kw" },
		func(s *logChainScope) { s.LogType = 3 },
	} {
		s := base
		mut(&s)
		if got := mysqlLogChainSourceClause(s, nil); got != "logs FORCE INDEX (idx_created_at_type)" {
			t.Errorf("稀有类型应强制 idx_created_at_type: %+v -> %s", s, got)
		}
	}

	// ★ token_name 单独用必须**仍然强制** ★
	// 它是前导通配 LIKE，用不上 idx_logs_token_name，行为与无筛选一致
	// （实测 2 天起优化器翻成 ALL/none；强制后 4531ms 出结果）。
	// 若把它当成「有筛选」，FROM 不强制、闸门也放行，2 天起必然 500。
	tk := base
	tk.TokenName = "abc"
	if got := mysqlLogChainSourceClause(tk, nil); !strings.Contains(got, "FORCE INDEX") {
		t.Errorf("token_name 单独用不通过索引收窄，应与无筛选同处理: %s", got)
	}
	// 但 token_name 搭配一个真能收窄的条件时，要让优化器自选。
	tk.ChannelID = 32
	if got := mysqlLogChainSourceClause(tk, nil); strings.Contains(got, "FORCE INDEX") {
		t.Errorf("token_name + channel_id 有可收窄条件，应让优化器自选: %s", got)
	}
}

// TestLogChainSourceClauseSkipsForceIndexOnNonMySQL SQLite 不认 FORCE INDEX。
//
// 单元测试的假生产库就是 SQLite。少了这道门，所有涉及假生产库的用例会一起报语法错。
// 与客户侧 logSourceClause 同一做法。
func TestLogChainSourceClauseSkipsForceIndexOnNonMySQL(t *testing.T) {
	m := newTestMonitor(t)
	// 无筛选 scope：若没有驱动门，这一格会拼出 FORCE INDEX。
	bare := logChainScope{FromTs: 1, ToTs: 2}
	if mysqlLogChainSourceClause(bare, nil) == "logs" {
		t.Fatal("用例前提不成立：该 scope 在 MySQL 下本应强制索引，否则测不出驱动门")
	}

	m.prodDB = newFakeProdDB(t) // SQLite
	if got := m.logChainSourceClause(bare, nil); got != "logs" {
		t.Errorf("非 MySQL 驱动不得拼 FORCE INDEX（SQLite 会报语法错）: %s", got)
	}

	// prodDB 为 nil 时也不能拼——快照只读模式下会走到这条路径。
	m.prodDB = nil
	if got := m.logChainSourceClause(bare, nil); got != "logs" {
		t.Errorf("prodDB 为 nil 时应返回裸 logs: %s", got)
	}
}

// TestLogChainQueryUsesSourceClause 钉住 queryLogChain 真的用了那个函数。
// 函数写对但 SQL 里没拼，等于没做——而两者各自的单测都会是绿的。
func TestLogChainQueryUsesSourceClause(t *testing.T) {
	src := logChainGoSource(t)
	if !strings.Contains(src, "m.logChainSourceClause(s, domainChans)") {
		t.Error("queryLogChain 的 FROM 未使用 logChainSourceClause，索引选择不生效")
	}
	if strings.Contains(src, `" FROM logs WHERE "`) {
		t.Error("queryLogChain 仍在拼裸 FROM logs，索引选择被绕过了")
	}
}

// TestLogChainGuardAndSourceClauseShareOneFilterJudgement 闸门与 FROM 的判据必须一致。
//
// 两处若各写一份，会漂成「闸门认为有筛选所以放行，FROM 却认为无筛选去强制索引」——
// 那种错配在生产上表现为某类查法莫名变慢，而单元测试各自都是绿的。
func TestLogChainGuardAndSourceClauseShareOneFilterJudgement(t *testing.T) {
	// 跨度足够长，保证闸门那条路径会被求值。
	long := logChainScope{FromTs: 0, ToTs: int64(logChainWideSpanMinDays+1) * 86400, Limit: 50}

	for _, tc := range []struct {
		name string
		mut  func(*logChainScope)
	}{
		{"无筛选", func(s *logChainScope) {}},
		{"error_only", func(s *logChainScope) { s.ErrorOnly = true }},
		{"channel_id", func(s *logChainScope) { s.ChannelID = 32 }},
		{"username", func(s *logChainScope) { s.Username = "客户甲" }},
		{"model", func(s *logChainScope) { s.Model = "m" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := long
			tc.mut(&s)
			guardBlocks := s.guardWideSpanWithoutFilter() != nil
			forces := strings.Contains(mysqlLogChainSourceClause(s, nil), "idx_created_at_id_rc26")
			// 闸门拦 ⟺ 无筛选 ⟺ FROM 强制。两者必须同步。
			if guardBlocks != forces {
				t.Errorf("判据漂了：闸门拦=%v 而 FROM 强制=%v。"+
					"两处必须共用 logChainHasNarrowingFilter", guardBlocks, forces)
			}
		})
	}
}

// TestLogChainDaysSpanned 自然日计数。边界：左闭右开，to 落在次日 00:00 算一天。
func TestLogChainDaysSpanned(t *testing.T) {
	d := func(s string) int64 {
		tm, err := time.ParseInLocation("2006-01-02 15:04:05", s, cstLocation)
		if err != nil {
			t.Fatalf("解析 %s: %v", s, err)
		}
		return tm.Unix()
	}
	cases := []struct {
		name     string
		from, to int64
		want     int
	}{
		{"同日整天", d("2026-08-26 00:00:00"), d("2026-08-27 00:00:00"), 1},
		{"同日部分", d("2026-08-26 00:00:00"), d("2026-08-26 15:30:00"), 1},
		{"跨两日", d("2026-08-25 00:00:00"), d("2026-08-27 00:00:00"), 2},
		{"跨三日", d("2026-08-24 00:00:00"), d("2026-08-27 00:00:00"), 3},
		{"非法区间", d("2026-08-26 00:00:00"), d("2026-08-26 00:00:00"), 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := logChainDaysSpanned(tc.from, tc.to); got != tc.want {
				t.Errorf("got=%d want=%d", got, tc.want)
			}
		})
	}
}

// TestLogChainGuardRejectsWideSpanWithoutFilter 多日无筛选必须被拦。
func TestLogChainGuardRejectsWideSpanWithoutFilter(t *testing.T) {
	now := time.Date(2026, 8, 26, 15, 30, 0, 0, cstLocation)

	// 门槛是 6，故 7 天起被拦。2/3/5 天由强制索引接住（实测 4988/5551/5984ms），
	// 不在这里断言——那些属于放行清单。
	// token_name 单独用也在内：它不通过索引收窄，实测 2 天起就超时。
	for _, q := range []string{"days=7", "days=10", "days=31",
		"days=7&token_name=abc", "from=2026-08-01&to=2026-08-26"} {
		_, err := parseLogChainScope(newLogChainCtx(q), now)
		if err == nil {
			t.Errorf("%s: 多日无筛选应被拦（该组合生产上必然 500）", q)
			continue
		}
		// 报错必须给出可执行的下一步，否则人只知道"不行"不知道"怎么办"。
		for _, want := range []string{"只看错误", "渠道", "缩到"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("%s: 报错未提 %q，人不知道该怎么改: %v", q, want, err)
			}
		}
	}
}

// TestLogChainGuardAllowsShortSpanAndFilteredQueries ★ 本组最要紧的一条 ★
//
// 闸门只拦「完全无筛选」。带筛选的多日查法实测大部分在预算内
// （channel_id 3.5s、user_id=130 1.1s、model 6.3s、group 6.7s），
// **拦宽了就是砍掉现在能用的查法**——那正是「不得妨碍既有功能」要防的。
//
// 页面恒发单日（logchain.js 的 from=to=同一天），也必须放行，
// 否则这道闸门会把整个排障页面打死。
func TestLogChainGuardAllowsShortSpanAndFilteredQueries(t *testing.T) {
	now := time.Date(2026, 8, 26, 15, 30, 0, 0, cstLocation)

	allowed := []struct {
		name  string
		query string
	}{
		// 页面真实请求形状：from=to=同一天。这条挂了整个排障页就打不开。
		{"页面单日（from=to）", "from=2026-08-26&to=2026-08-26"},
		{"默认（未传 days）", ""},
		// 无筛选放行到 5 天，靠 logChainSourceClause 的强制索引接住。
		// 实测（08-27 10:32，表 126 万行）：1 天 2587ms、2 天 4988ms、
		// 3 天 5551ms、5 天 5984ms，全部在 8 秒预算内。
		{"1 天无筛选", "days=1"},
		{"2 天无筛选（靠强制索引）", "days=2"},
		{"3 天无筛选（靠强制索引）", "days=3"},
		{"5 天无筛选（门槛边界内）", "days=5"},
		// 以下都是 31 天带筛选，实测全部在预算内。
		{"31 天 + 只看错误", "days=31&error_only=true"},
		{"31 天 + type", "days=31&type=2"},
		{"31 天 + 异常档", "days=31&anomaly=all"},
		{"31 天 + 渠道", "days=31&channel_id=32"},
		{"31 天 + 客户 ID", "days=31&user_id=130"},
		{"31 天 + 模型", "days=31&model=gpt-5.4"},
		{"31 天 + 分组", "days=31&group=default"},
		// 令牌名单独用**不**在放行清单里：它不通过索引收窄，实测 2 天起就超时。
		// 搭配一个真能收窄的条件才放行。
		{"31 天 + 令牌名 + 渠道", "days=31&token_name=abc&channel_id=32"},
		{"31 天 + Request ID", "days=31&request_id=xyz"},
		{"31 天 + 上游域名", "days=31&domain=example.com"},
		// 关键词已被 scopeKeywordToErrors 强制为 error_only，算有筛选。
		{"31 天 + 关键词", "days=31&keyword=timeout"},
	}
	for _, tc := range allowed {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseLogChainScope(newLogChainCtx(tc.query), now); err != nil {
				t.Errorf("这个查法当前可用，闸门不得拦: %v", err)
			}
		})
	}
}

// TestLogChainWhereIncludesErrorLogs 钉住最关键的口径:排障必须能看到 type=5。
// 事实表是 type IN (2,6),照抄过来就会把错误日志全滤掉,这正是本接口不建在事实表上的原因。
func TestLogChainWhereIncludesErrorLogs(t *testing.T) {
	base := logChainScope{FromTs: 100, ToTs: 200, Limit: 50}

	where, _ := logChainWhere(base, nil)
	if !strings.Contains(where, "type IN (2,5)") {
		t.Errorf("默认应含错误日志(type IN (2,5)): %s", where)
	}
	if strings.Contains(where, "type IN (2,6)") {
		t.Error("误用了事实表口径 type IN (2,6),会滤掉全部错误日志")
	}

	errOnly := base
	errOnly.ErrorOnly = true
	if where, _ := logChainWhere(errOnly, nil); !strings.Contains(where, "type = 5") {
		t.Errorf("error_only 应筛 type=5: %s", where)
	}

	// 渠道测试流量必须排除,否则自测请求混进客户排障结果。
	if !strings.Contains(where, "NOT (") {
		t.Errorf("未排除渠道测试流量: %s", where)
	}
}

// TestLogChainWhereParameterizesUserInput 所有用户可控值必须走占位符。
// 直接把 keyword/token_name 拼进 SQL 是注入,且 LIKE 通配符不转义会拖慢生产库查询。
func TestLogChainWhereParameterizesUserInput(t *testing.T) {
	s := logChainScope{
		FromTs: 100, ToTs: 200, Limit: 50,
		UserID: 7, ChannelID: 12, Model: "gpt-4o", Group: "vip",
		TokenName: "50%_off", RequestID: "req-1", Keyword: "'; DROP TABLE logs; --",
		BeforeTs: 150, BeforeID: 999,
	}
	where, args := logChainWhere(s, []int64{3, 4})

	if strings.Contains(where, "DROP TABLE") || strings.Contains(where, "gpt-4o") {
		t.Fatalf("用户输入被拼进 SQL: %s", where)
	}
	if n := strings.Count(where, "?"); n != len(args) {
		t.Errorf("占位符与参数数量不匹配: 占位符=%d 参数=%d\nSQL: %s", n, len(args), where)
	}
	// LIKE 值必须带转义:未转义的 % 和 _ 会变成泛匹配。
	foundEscaped := false
	for _, a := range args {
		if str, ok := a.(string); ok && strings.Contains(str, "50!%!_off") {
			foundEscaped = true
		}
	}
	if !foundEscaped {
		t.Errorf("token_name 的 LIKE 通配符未转义: args=%v", args)
	}
	if !strings.Contains(where, "ESCAPE '!'") {
		t.Errorf("LIKE 缺少 ESCAPE 子句: %s", where)
	}
	if !strings.Contains(where, "created_at < ? OR (created_at = ? AND id < ?)") {
		t.Errorf("复合游标条件缺失: %s", where)
	}
}

// TestLogChainOrdersByOccurrenceTime 排序必须按发生时间，不能按 id。
//
// new-api 在请求**完成时**写日志：一个耗时 60s 的超时请求会比后发起、快速失败的
// 请求更晚写入，因此 id 序 ≠ 发生时间序。用户要求"按发生错误的时间顺序排列"，
// 这条在 fixture 实测中真实暴露过（15:40、14:02、09:13 排在 13:22 之前）。
func TestLogChainOrdersByOccurrenceTime(t *testing.T) {
	// queryLogChain 在 prodDB 为 nil 时提前返回，拿不到完整 SQL；
	// 故直接断言排序子句本身——实现与测试共用 logChainOrderBySQL 这一份字面量，
	// 不会出现"改了 SQL 但测试还在断言旧写法"的漂移。
	sql := logChainOrderBySQL(false)
	if !strings.Contains(sql, "created_at DESC") {
		t.Errorf("必须按 created_at 倒序: %s", sql)
	}
	if !strings.Contains(sql, "id DESC") {
		t.Errorf("同秒多条需用 id 破平以保证顺序稳定: %s", sql)
	}
	if strings.HasPrefix(strings.TrimSpace(sql), "ORDER BY id DESC") {
		t.Error("不得以 id 为首要排序键：id 序不等于发生时间序")
	}
	// 正序方向同样要以 created_at 为首要键。
	if asc := logChainOrderBySQL(true); !strings.Contains(asc, "created_at ASC") ||
		!strings.Contains(asc, "id ASC") {
		t.Errorf("正序也须按 created_at 为首要键并用 id 破平: %s", asc)
	}
}

// TestLogChainCursorFollowsSortDirection 游标比较方向必须跟随排序方向：
// 倒序取更早的(<)，正序取更晚的(>)。方向写死会让"加载更多"在正序下往回翻，
// 重复吐出已经看过的行——这类 bug 首页看不出来，只在翻第二页时才暴露。
func TestLogChainCursorFollowsSortDirection(t *testing.T) {
	base := logChainScope{FromTs: 100, ToTs: 200, Limit: 50, BeforeTs: 150, BeforeID: 9}

	// 必须只比对"游标带来的增量"，不能拿整串 WHERE 去搜片段：
	// 时间窗上界本身就是 `created_at < ?`，与排序方向无关且恒存在，
	// 直接搜会把它当成游标条件，做出假判断。
	cursorClause := func(s logChainScope) string {
		withCursor, _ := logChainWhere(s, nil)
		noCursor := s
		noCursor.BeforeTs, noCursor.BeforeID = 0, 0
		base, _ := logChainWhere(noCursor, nil)
		return strings.TrimPrefix(withCursor, base)
	}

	desc := base
	descCur := cursorClause(desc)
	if !strings.Contains(descCur, "created_at < ?") || !strings.Contains(descCur, "id < ?") {
		t.Errorf("倒序游标应取更早的(<): %s", descCur)
	}
	if strings.Contains(descCur, ">") {
		t.Errorf("倒序游标不应出现 >: %s", descCur)
	}

	asc := base
	asc.Asc = true
	ascCur := cursorClause(asc)
	if !strings.Contains(ascCur, "created_at > ?") || !strings.Contains(ascCur, "id > ?") {
		t.Errorf("正序游标应取更晚的(>): %s", ascCur)
	}
	if strings.Contains(ascCur, "<") {
		t.Errorf("正序游标不应出现 <: %s", ascCur)
	}

	// 方向变了但参数个数与占位符仍须匹配，否则 driver 直接报错。
	ascWhere, ascArgs := logChainWhere(asc, nil)
	if n := strings.Count(ascWhere, "?"); n != len(ascArgs) {
		t.Errorf("占位符与参数数量不匹配: 占位符=%d 参数=%d", n, len(ascArgs))
	}
}

// TestParseLogChainScopeOrderParam order 只认 "asc"，其余一律默认倒序。
// 不把用户字符串带进 SQL（只转 bool），因此不存在排序注入。
func TestParseLogChainScopeOrderParam(t *testing.T) {
	now := time.Date(2026, 8, 20, 12, 0, 0, 0, cstLocation)
	cases := map[string]bool{
		"":                 false, // 默认倒序
		"order=asc":        true,
		"order=ASC":        true, // 大小写不敏感
		"order=desc":       false,
		"order=created_at": false, // 非法值走默认，不报错也不进 SQL
		"order=id+DESC--":  false, // 注入尝试同样只落成 false
		"order=%20asc%20":  true,  // 前后空格应被 TrimSpace 吃掉
	}
	for q, wantAsc := range cases {
		s, err := parseLogChainScope(newLogChainCtx(q), now)
		if err != nil {
			t.Fatalf("%q 不应报错: %v", q, err)
		}
		if s.Asc != wantAsc {
			t.Errorf("%q: Asc=%v want=%v", q, s.Asc, wantAsc)
		}
	}
}

// TestLogChainCursorRequiresBothParts 游标是 (created_at, id) 复合键，
// 只给一半无法定位续查位置。静默忽略会让"加载更多"从头再来、出现重复行。
func TestLogChainCursorRequiresBothParts(t *testing.T) {
	now := time.Date(2026, 8, 20, 12, 0, 0, 0, cstLocation)
	for _, q := range []string{"before_id=100", "before_ts=1700000000"} {
		if _, err := parseLogChainScope(newLogChainCtx(q), now); err == nil {
			t.Errorf("只提供半个游标应报错: %s", q)
		}
	}
	s, err := parseLogChainScope(newLogChainCtx("before_ts=1700000000&before_id=100"), now)
	if err != nil {
		t.Fatalf("成对提供游标应放行: %v", err)
	}
	if s.BeforeTs != 1700000000 || s.BeforeID != 100 {
		t.Errorf("游标解析错误: ts=%d id=%d", s.BeforeTs, s.BeforeID)
	}
}

// TestLogChainAnomalyRejectsConflicts 三类冲突必须显式报错，不静默忽略。
// 静默的后果是人拿着错的结果当真：与 error_only 同传必然 0 行（交集为空）、
// 与 type≠2 同传同理、取值拼错会退化成"全部请求"而人以为在看异常清单。
func TestLogChainAnomalyRejectsConflicts(t *testing.T) {
	now := time.Date(2026, 8, 20, 12, 0, 0, 0, cstLocation)
	for _, q := range []string{
		"anomaly=stream&error_only=true",
		"anomaly=billing&type=5",
		"anomaly=bogus",
		"anomaly=STREAM", // 取值大小写敏感，避免与后端 SQL 常量不一致
	} {
		if _, err := parseLogChainScope(newLogChainCtx(q), now); err == nil {
			t.Errorf("%q 应被拒绝", q)
		}
	}
	// 合法组合必须放行，且 type=2 与异常不冲突（异常判据本身就限定 type=2）。
	for _, q := range []string{
		"anomaly=stream", "anomaly=billing", "anomaly=billing_unpaid",
		"anomaly=billing_free", "anomaly=all", "anomaly=stream&type=2",
	} {
		if _, err := parseLogChainScope(newLogChainCtx(q), now); err != nil {
			t.Errorf("%q 应放行: %v", q, err)
		}
	}
}

// TestLogChainStreamAnomalyUsesExclusion 流状态必须用排除法而非枚举法。
// 枚举漏掉的新取值会被静默吞掉 —— new-api 升级新增 end_reason 时，
// 枚举写法会假装它不存在，而排障最怕"没见过的情况被藏起来"。
func TestLogChainStreamAnomalyUsesExclusion(t *testing.T) {
	sql := logChainAnomalySQL(anomalyStream)
	// 断言"用了 NOT IN 排除法"这个性质，而不是某种拼接写法：
	// 名单加成员（如 2026-08-21 加入 done）时字面量会变，但行为没变。
	// 绑死字面量的断言会在这种情况下变红，属测试过度绑定。
	if !strings.Contains(sql, "NOT IN (") {
		t.Errorf("必须用 NOT IN 排除法: %s", sql)
	}
	// 名单里每个正常值都必须出现在排除列表里。空串代表非流式请求
	// （other 里没有 stream_status），漏掉它会让全部非流式请求被判成异常。
	for _, normal := range logChainNormalEndReasons {
		if !strings.Contains(sql, "'"+normal+"'") {
			t.Errorf("排除列表缺正常取值 %q: %s", normal, sql)
		}
	}
	// 出现具体**故障**值的枚举，说明退回了枚举法——那会让新取值被静默吞掉。
	//
	// 注意 client_gone 不在这个名单里：它已独立成一档（anomalyClientGone），
	// 因此**合法地出现在排除列表**（NOT IN）中。这与"枚举故障值"是两件事：
	//   枚举法（错）：end_reason IN ('client_gone','timeout',...)  ← 漏掉的新值被吞
	//   排除法（对）：end_reason NOT IN ('','eof','done','client_gone') ← 新值仍会落进来
	for _, enumerated := range []string{"'timeout'", "'scanner_error'", "'panic'", "'ping_fail'"} {
		if strings.Contains(sql, enumerated) {
			t.Errorf("不得枚举具体故障值(%s)，新取值会被吞掉: %s", enumerated, sql)
		}
	}
	// 排除法的核心性质：必须是 NOT IN 而不是 IN。写成 IN 就是枚举法了。
	if strings.Contains(sql, anomalyEndReasonSQL+" IN (") {
		t.Errorf("流故障判据必须用 NOT IN（排除法），出现正向 IN 说明退回枚举: %s", sql)
	}
	// client_gone 必须被排除出「流故障」这一档——它已独立成档。
	if !strings.Contains(sql, "'"+logChainClientGoneEndReason+"'") {
		t.Errorf("流故障判据应把 client_gone 排除在外（它已独立成档）: %s", sql)
	}
	// 流状态只在消费日志上有意义；不限定会与「错误」筛选重叠、双重计数。
	if !strings.Contains(sql, "type = 2") {
		t.Errorf("流异常须限定 type=2: %s", sql)
	}
}

// TestLogChainNormalEndReasonsSharedBySQLAndTags 正常结束名单必须两侧共用。
//
// 背景：done 曾被误判成"流未正常结束"。2026-08-21 在生产真实数据上发现——
// 当天 20 条 done 全部真交付（平均 741 输出 token、31 秒），与 eof 无实质差别。
// 这个误报只能靠真数据发现：代码、注释、文档里都没有 done 这个取值。
//
// 修法不是"在两处各加一个值"，而是把名单收成单一事实源，让漂移不可能发生。
func TestLogChainNormalEndReasonsSharedBySQLAndTags(t *testing.T) {
	// 名单里的每个取值：SQL 侧必须排除，Go 侧必须判为正常，两者不得分歧。
	for _, normal := range logChainNormalEndReasons {
		if !logChainIsNormalEndReason(normal) {
			t.Errorf("Go 侧未把名单成员 %q 判为正常", normal)
		}
		if !strings.Contains(logChainStreamAnomalySQL(), "'"+normal+"'") {
			t.Errorf("SQL 侧未排除名单成员 %q", normal)
		}
		// 标签侧同样不得给它打 stream 标签。
		row := LogChainRow{Type: 2, ModelName: "gpt-4o", EndReason: normal, CompletionTokens: 10}
		for _, tag := range logChainAnomalyTags(row, 100) {
			if tag == "stream" {
				t.Errorf("正常取值 %q 不应被打 stream 标签", normal)
			}
		}
	}
	// done 必须在名单里——这是本次修复的实质内容，写成显式断言防止被回退。
	if !logChainIsNormalEndReason("done") {
		t.Error("done 是正常结束（生产实测 20/20 真交付），不得判为流异常")
	}
	// 反向：没见过的新取值仍必须算异常，排除法的意义就在这里。
	if logChainIsNormalEndReason("brand_new_reason_v9") {
		t.Error("未知取值必须算异常，否则 new-api 新增取值会被静默吞掉")
	}
	// client_gone 不能塞进只看 end_reason 的正常名单：它还要结合输出量、耗时和
	// error_count 判断。单独的枚举值既不等于正常，也不等于异常。
	if logChainIsNormalEndReason("client_gone") {
		t.Error("client_gone 必须走带输出量和 3 秒边界的专用判据")
	}
}

func TestLogChainClientGoneThreeSecondBoundary(t *testing.T) {
	cases := []struct {
		name       string
		row        LogChainRow
		benign     bool
		actionable bool
	}{
		{"已有输出不论耗时都正常", LogChainRow{EndReason: "client_gone", CompletionTokens: 1, UseTime: 60}, true, false},
		{"零输出恰好三秒正常", LogChainRow{EndReason: "client_gone", UseTime: 3}, true, false},
		{"零输出超过三秒异常", LogChainRow{EndReason: "client_gone", UseTime: 4}, false, true},
		{"非法负耗时不冒充快速取消", LogChainRow{EndReason: "client_gone", UseTime: -1}, false, true},
		{"流内真错误优先", LogChainRow{EndReason: "client_gone", CompletionTokens: 1, UseTime: 1, StreamErrorCount: 1}, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := logChainIsBenignClientGone(tc.row); got != tc.benign {
				t.Errorf("benign=%v want=%v", got, tc.benign)
			}
			if got := logChainIsActionableClientGone(tc.row); got != tc.actionable {
				t.Errorf("actionable=%v want=%v", got, tc.actionable)
			}
		})
	}
}

// TestLogChainBillingAnomalyThreeDirections 消费异常三个方向都要，且各有必须的排除项。
func TestLogChainBillingAnomalyThreeDirections(t *testing.T) {
	unpaid := logChainAnomalySQL(anomalyBillingUnpaid)
	undeliveredUnbilled := logChainAnomalySQL(anomalyUndeliveredUnbilled)
	free := logChainAnomalySQL(anomalyBillingFree)

	// 扣费未交付：客户付了钱没拿到内容。
	if !strings.Contains(unpaid, "quota > 0") || !strings.Contains(unpaid, "completion_tokens = 0") {
		t.Errorf("扣费未交付判据错: %s", unpaid)
	}
	// 未交付未扣费：稳定性 B2，文本请求没有任何输出，也没有产生费用。
	if !strings.Contains(undeliveredUnbilled, "quota = 0") || !strings.Contains(undeliveredUnbilled, "completion_tokens = 0") {
		t.Errorf("未交付未扣费判据错: %s", undeliveredUnbilled)
	}
	// 交付未扣费：方向相反，亏的是我方。
	if !strings.Contains(free, "quota = 0") || !strings.Contains(free, "completion_tokens > 0") {
		t.Errorf("交付未扣费判据错: %s", free)
	}
	// 两个方向都必须排除天然无输出模型，否则 embedding 类被整类误判。
	// 按名单里的关键词逐个查，而不是断言某种拼接写法——SQL 从 REGEXP 改成
	// LOWER(...) NOT LIKE 链（为了能在 SQLite 假生产源上真执行）时，
	// 断言写法的测试会红而行为并未改变，那属于测试过度绑定字面量。
	for name, sql := range map[string]string{
		"扣费未交付": unpaid, "未交付未扣费": undeliveredUnbilled, "交付未扣费": free,
	} {
		for _, kw := range logChainNoOutputModelKeywords {
			if !strings.Contains(sql, kw) {
				t.Errorf("%s 未排除天然无输出模型 %q: %s", name, kw, sql)
			}
		}
	}
	// 订阅计费的 quota 恒为 0 属正常。不排除会把所有订阅客户整批误报成漏计费。
	if !strings.Contains(free, "billing_source") || !strings.Contains(free, "<> 'subscription'") {
		t.Errorf("交付未扣费必须排除订阅计费: %s", free)
	}
	// billing 聚合必须真的把三个方向都包含进去。
	both := logChainAnomalySQL(anomalyBilling)
	if !strings.Contains(both, "quota > 0") || !strings.Contains(both, "quota = 0") ||
		!strings.Contains(both, "completion_tokens = 0") || !strings.Contains(both, "completion_tokens > 0") {
		t.Errorf("billing 应含三个方向: %s", both)
	}
	// 判"是否真交付"只能用 completion_tokens：frt 只证明上游开口（任何 data: 行都置位）。
	if strings.Contains(both, "$.frt") {
		t.Error("不得用 frt 判断是否交付")
	}
}

// TestLogChainAnomalyNeverReadsEndError end_error 是自由文本，可能含 "panic" 等词，
// 参与判定会误命中。它只能出现在展示路径，不能进任何判定 SQL。
func TestLogChainAnomalyNeverReadsEndError(t *testing.T) {
	for _, kind := range []string{
		anomalyStream, anomalyBilling, anomalyBillingUnpaid, anomalyUndeliveredUnbilled, anomalyBillingFree, anomalyAll,
	} {
		if strings.Contains(logChainAnomalySQL(kind), "end_error") {
			t.Errorf("%s 的判定 SQL 不得读 end_error（自由文本会误命中）", kind)
		}
	}
}

// TestLogChainAnomalyUnknownKindFailsClosed 未知 kind 必须返回恒假而非恒真。
// 万一将来有人绕过解析层校验调进来，宁可查不到，也不要把全部请求当异常吐出去。
func TestLogChainAnomalyUnknownKindFailsClosed(t *testing.T) {
	if got := logChainAnomalySQL("never-valid"); got != "1 = 0" {
		t.Errorf("未知 kind 应 fail-closed 返回 1 = 0，实际: %s", got)
	}
}

// TestLogChainDoesNotAlterStabilityPredicates 稳定性与排障页共用一份
// fail-safe 交付异常口径：明确排除正常结束和 client_gone，未知的
// 非空结束原因则不得被静默当作成功。
func TestLogChainDoesNotAlterStabilityPredicates(t *testing.T) {
	got := expandAnomalyPredicates("SUM({{STREAMBAD}}) AS s")
	if !strings.Contains(got, "NOT IN ('','eof','done','client_gone')") {
		t.Errorf("稳定性口径未明确排除正常/客户断连结束: %s", got)
	}
	if !strings.Contains(got, "error_count") || !strings.Contains(got, "> 0") {
		t.Errorf("稳定性口径遗漏显式流式错误计数: %s", got)
	}
}

// TestLogChainAnomalyTagsMatchSQL 标签侧与 SQL 侧口径必须一致。
// 两处各写一份是有意的（SQL 在库里筛，标签给已捞回的行打标记），
// 但不一致会产生"筛出来了却没标签"这种自相矛盾的结果。
func TestLogChainAnomalyTagsMatchSQL(t *testing.T) {
	cases := []struct {
		name  string
		row   LogChainRow
		quota int64
		want  []string
	}{
		{"正常结束不打标签", LogChainRow{Type: 2, ModelName: "gpt-4o", EndReason: "eof", CompletionTokens: 10}, 100, nil},
		{"非流式无 stream_status", LogChainRow{Type: 2, ModelName: "gpt-4o", EndReason: "", CompletionTokens: 10}, 100, nil},
		{"客户端断连已有输出算正常", LogChainRow{Type: 2, ModelName: "gpt-4o", EndReason: "client_gone", CompletionTokens: 5, UseTime: 60}, 100, nil},
		{"客户端断连零输出三秒内算正常", LogChainRow{Type: 2, ModelName: "gpt-4o", EndReason: "client_gone", CompletionTokens: 0, UseTime: 3, RequestPath: "/v1/chat/completions"}, 100, nil},
		// 断连且流内有错误计数 → 按流故障处理（真出过错比"客户走了"更要紧）。
		{"断连但流内出过错按故障算", LogChainRow{Type: 2, ModelName: "gpt-4o", EndReason: "client_gone", StreamErrorCount: 1, CompletionTokens: 5}, 100, []string{"stream"}},
		{"未见过的新取值也算流故障", LogChainRow{Type: 2, ModelName: "gpt-4o", EndReason: "brand_new_reason", CompletionTokens: 5}, 100, []string{"stream"}},
		{"流错误计数>0", LogChainRow{Type: 2, ModelName: "gpt-4o", EndReason: "eof", StreamErrorCount: 2, CompletionTokens: 5}, 100, []string{"stream"}},
		// RequestPath 必填：扣费未交付以端点白名单为主判据（RB-02），
		// 不带路径的行按"非文本端点"处理而不命中——那是有意的保守行为。
		{"扣费未交付", LogChainRow{Type: 2, ModelName: "gpt-4o", EndReason: "eof", CompletionTokens: 0, RequestPath: "/v1/chat/completions"}, 100, []string{"billing_unpaid"}},
		{"交付未扣费", LogChainRow{Type: 2, ModelName: "gpt-4o", EndReason: "eof", CompletionTokens: 8}, 0, []string{"billing_free"}},
		{"订阅计费不算漏收", LogChainRow{Type: 2, ModelName: "gpt-4o", EndReason: "eof", CompletionTokens: 8, BillingSource: "subscription"}, 0, nil},
		{"embedding 天然无输出不算异常", LogChainRow{Type: 2, ModelName: "text-embedding-3-small", EndReason: "eof", CompletionTokens: 0}, 100, nil},
		{"rerank 同理", LogChainRow{Type: 2, ModelName: "bge-reranker-v2", EndReason: "eof", CompletionTokens: 0}, 100, nil},
		{"超过三秒可同时命中两类", LogChainRow{Type: 2, ModelName: "gpt-4o", EndReason: "client_gone", CompletionTokens: 0, UseTime: 4, RequestPath: "/v1/chat/completions"}, 100, []string{"client_gone", "billing_unpaid"}},
		{"错误日志不打异常标签", LogChainRow{Type: 5, ModelName: "gpt-4o", EndReason: "client_gone"}, 0, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := logChainAnomalyTags(tc.row, tc.quota)
			if len(got) != len(tc.want) {
				t.Fatalf("标签数不符: got=%v want=%v", got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Errorf("标签[%d]: got=%q want=%q", i, got[i], tc.want[i])
				}
			}
		})
	}
}

func TestLogChainAnomalyTagsUnknownQuotaDoesNotInventZero(t *testing.T) {
	row := LogChainRow{Type: 2, ModelName: "gpt-4o", RequestPath: "/v1/chat/completions", EndReason: "eof", CompletionTokens: 0}
	if got := logChainAnomalyTagsKnown(row, 0, false); len(got) != 0 {
		t.Fatalf("SQL NULL quota must not be treated as observed zero: %v", got)
	}
	if got := logChainAnomalyTagsKnown(row, 0, true); !hasProtocolTag(got, anomalyUndeliveredUnbilled) {
		t.Fatalf("observed zero quota should retain the undelivered-unbilled tag: %v", got)
	}
}

// TestLogChainNoOutputModelListMatchesSQL 无输出模型名单两侧必须同步。
//
// 名单本身已收成单一事实源（logChainNoOutputModelKeywords），SQL 与 Go 侧都从它生成，
// 所以"漂移"在结构上已不可能。这个测试改为验两件仍可能出错的事：
//  1. SQL 生成确实把每个关键词都用上了（漏拼一个不会编译报错）
//  2. Go 侧的匹配语义是"子串命中"，与 SQL 的 LIKE '%kw%' 一致
//
// 真正的两侧一致性由 TestLogChainAnomalySQLMatchesTagsOnRealRows 用执行验证，
// 那个测试会把 SQL 筛出来的行再过一遍标签函数逐行比对。
func TestLogChainNoOutputModelListMatchesSQL(t *testing.T) {
	sql := logChainNoOutputModelSQL()
	for _, kw := range logChainNoOutputModelKeywords {
		if !strings.Contains(sql, kw) {
			t.Errorf("SQL 名单缺 %q: %s", kw, sql)
		}
		if !logChainNoOutputModel("prefix-" + kw + "-suffix") {
			t.Errorf("Go 侧未识别 %q", kw)
		}
		// 大小写不敏感：SQL 侧用 LOWER(model_name)，Go 侧用 strings.ToLower，
		// 两者都不得依赖库的 collation 恰好是 _ci。
		if !logChainNoOutputModel("PREFIX-" + strings.ToUpper(kw) + "-SUFFIX") {
			t.Errorf("Go 侧对大写 %q 应同样识别", kw)
		}
	}
	if logChainNoOutputModel("gpt-4o") || logChainNoOutputModel("claude-sonnet-4") {
		t.Error("常规对话模型不应被判为天然无输出")
	}
}

func TestAttachChannelSnapsMarksUnresolved(t *testing.T) {
	m := newTestMonitor(t)
	if err := m.replaceChannelSnaps([]ChannelSnap{
		{ID: 1, Name: "relay-a", Vendor: "OpenAI", BaseDomain: "a.example", Status: 1, UpdatedAt: 100},
		{ID: 2, Name: "gone", Vendor: "Anthropic", BaseDomain: "b.example", Status: 1, UpdatedAt: 100},
	}, 100); err != nil {
		t.Fatalf("replaceChannelSnaps: %v", err)
	}
	// 渠道 2 已从 new-api 删除:快照保留,排障仍要能显示主域名。
	if err := m.replaceChannelSnaps([]ChannelSnap{
		{ID: 1, Name: "relay-a", Vendor: "OpenAI", BaseDomain: "a.example", Status: 1, UpdatedAt: 200},
	}, 200); err != nil {
		t.Fatalf("replaceChannelSnaps 二次: %v", err)
	}

	rows := []LogChainRow{
		{ID: 10, ChannelID: 1},
		{ID: 11, ChannelID: 2},   // 已删除但有快照
		{ID: 12, ChannelID: 777}, // 快照没覆盖
		{ID: 13, ChannelID: 0},   // 未打到渠道
	}
	if err := m.attachChannelSnaps(context.Background(), rows); err != nil {
		t.Fatalf("attachChannelSnaps: %v", err)
	}

	if rows[0].UpstreamDomain != "a.example" || rows[0].ChannelName != "relay-a" {
		t.Errorf("正常渠道未补全: %+v", rows[0])
	}
	if rows[0].ChannelUnresolved {
		t.Error("正常渠道被误标 unresolved")
	}
	if rows[1].UpstreamDomain != "b.example" {
		t.Errorf("已删除渠道应仍能显示主域名: %+v", rows[1])
	}
	if !rows[1].ChannelDeleted {
		t.Error("已删除渠道未标 ChannelDeleted")
	}
	if !rows[2].ChannelUnresolved {
		t.Error("快照缺失的渠道必须标 unresolved,不能留空字段冒充“没有上游域名”")
	}
	if rows[2].UpstreamDomain != "" {
		t.Errorf("快照缺失时不应编造域名: %+v", rows[2])
	}
	// channel_id=0 是"未打到渠道",既不该补全也不该标 unresolved(它本就没有渠道)。
	if rows[3].ChannelUnresolved {
		t.Error("channel_id=0 不应标 unresolved:它的语义是未打到渠道,不是快照缺失")
	}
}

func TestResolveDomainChannelIDs(t *testing.T) {
	m := newTestMonitor(t)
	if err := m.replaceChannelSnaps([]ChannelSnap{
		{ID: 1, Name: "a1", BaseDomain: "shared.example", Status: 1, UpdatedAt: 100},
		{ID: 2, Name: "a2", BaseDomain: "shared.example", Status: 2, UpdatedAt: 100},
		{ID: 3, Name: "b1", BaseDomain: "other.example", Status: 1, UpdatedAt: 100},
	}, 100); err != nil {
		t.Fatalf("replaceChannelSnaps: %v", err)
	}
	ids, truncated, err := m.resolveDomainChannelIDs(context.Background(), "shared.example")
	if err != nil {
		t.Fatalf("resolveDomainChannelIDs: %v", err)
	}
	if truncated {
		t.Error("3 个渠道不应触发截断")
	}
	if len(ids) != 2 {
		t.Fatalf("应反查到 2 个渠道(含已禁用): got=%v", ids)
	}
	// 空域名不查库,直接空集。
	if ids, _, err := m.resolveDomainChannelIDs(context.Background(), ""); err != nil || len(ids) != 0 {
		t.Errorf("空域名应返回空集: ids=%v err=%v", ids, err)
	}
}

// TestLogChainGateTimeoutDoesNotStarveExistingFeatures 排障接口与客户 Portal 的日志
// 计数/分页共用 usageDetailGate,而该泳道容量为 1(monitor.go:115)。本接口每多占 1 秒,
// 就是客户查自己日志时多排队 1 秒。
//
// 既有调用方 countGroupLogs / queryGroupLogs 都用 15s。本接口不得放长——
// 排障是内部功能,不能挤占客户功能。谁把 logChainGateTimeout 改大,这个测试就红。
func TestLogChainGateTimeoutDoesNotStarveExistingFeatures(t *testing.T) {
	const existingLaneTimeout = 15 * time.Second // usage.go countGroupLogs / queryGroupLogs
	if logChainGateTimeout > existingLaneTimeout {
		t.Fatalf("排障闸门超时(%v)超过既有调用方(%v):容量 1 的泳道会被内部功能挤占,"+
			"客户查日志将多排队 %v", logChainGateTimeout, existingLaneTimeout,
			logChainGateTimeout-existingLaneTimeout)
	}
	// 生产库单条 SQL 的 MAX_EXECUTION_TIME 也必须落在闸门超时之内,
	// 否则闸门先超时释放、SQL 仍在生产库上跑,等于绕过了并发控制。
	if time.Duration(logChainQueryTimeoutMS)*time.Millisecond >= logChainGateTimeout {
		t.Errorf("MAX_EXECUTION_TIME(%dms) 应小于闸门超时(%v)",
			logChainQueryTimeoutMS, logChainGateTimeout)
	}
}

func TestServeLogChainRequestsRejectsInvalidMinuteRangeBeforeProdQuery(t *testing.T) {
	m := newTestMonitor(t)
	m.cfg.LocalSnapshotOnly = true // prodDB=nil；若解析没先拦，会返回“生产库未连接”而不是 400 时间错误。

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET",
		"/logchain/requests?from=2026-09-08&to=2026-09-08&from_time=10%3A30&to_time=09%3A30", nil)

	m.serveLogChainRequests(c)

	if w.Code != http.StatusBadRequest {
		t.Fatalf("非法分钟范围应在接触生产库前返回 400: code=%d body=%s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "from_time") {
		t.Fatalf("400 应明确指出分钟范围错误: %s", w.Body.String())
	}
	if strings.Contains(w.Body.String(), "生产库未连接") {
		t.Fatalf("非法输入不应进入生产查询路径: %s", w.Body.String())
	}
}

// TestServeLogChainRequestsRequiresPickingAmbiguousUsername 同名客户必须由人选择。
//
// 主站不保证 username 唯一。把多个同名客户的请求混成一份时，页面看起来像
// “这一个客户的问题”，据此得出的结论会落到错的客户身上。
func TestServeLogChainRequestsRequiresPickingAmbiguousUsername(t *testing.T) {
	m := newTestMonitor(t)
	m.cfg.LocalSnapshotOnly = true // prodDB=nil：若没先拦，会返回“生产库未连接”而不是同名冲突。
	if err := m.storeDB.Create(&[]UserDirectoryEntry{
		{UserID: 101, Username: "同名客户", Grp: "default", SyncedAt: 1},
		{UserID: 205, Username: "同名客户", Grp: "vip", SyncedAt: 1},
		{UserID: 310, Username: "唯一客户", Grp: "default", SyncedAt: 1},
	}).Error; err != nil {
		t.Fatal(err)
	}

	do := func(query string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", "/logchain/requests?"+query, nil)
		m.serveLogChainRequests(c)
		return w
	}

	w := do("username=" + url.QueryEscape("同名客户"))
	if w.Code != http.StatusBadRequest {
		t.Fatalf("同名客户必须要求选择: code=%d body=%s", w.Code, w.Body.String())
	}
	var got struct {
		UsernameAmbiguous bool `json:"username_ambiguous"`
		Candidates        []struct {
			UserID   int64  `json:"user_id"`
			Username string `json:"username"`
		} `json:"candidates"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatalf("响应不可解析: %v", err)
	}
	if !got.UsernameAmbiguous || len(got.Candidates) != 2 ||
		got.Candidates[0].UserID != 101 || got.Candidates[1].UserID != 205 {
		t.Fatalf("必须交出全部候选客户 ID: %s", w.Body.String())
	}
	if strings.Contains(w.Body.String(), "生产库未连接") {
		t.Fatalf("同名冲突不应进入生产查询路径: %s", w.Body.String())
	}

	// 指定客户 ID 后不再拦截：身份已经明确。
	if w := do("username=" + url.QueryEscape("同名客户") + "&user_id=101"); strings.Contains(w.Body.String(), "username_ambiguous") {
		t.Fatalf("已指定客户 ID 不应再要求选择: %s", w.Body.String())
	}
	// 唯一同名客户照常查询，不得因为这道校验多一步点击。
	if w := do("username=" + url.QueryEscape("唯一客户")); strings.Contains(w.Body.String(), "username_ambiguous") {
		t.Fatalf("唯一客户名不应要求选择: %s", w.Body.String())
	}
}

// TestServeLogChainRequestsGuardsLocalSnapshotOnly 本地快照模式下 prodDB 为 nil,
// 必须返回可读错误而不是 panic。8202 验收环境正是这个模式。
func TestServeLogChainRequestsGuardsLocalSnapshotOnly(t *testing.T) {
	m := newTestMonitor(t)
	m.cfg.LocalSnapshotOnly = true // prodDB 保持 nil

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "/logchain/requests?"+url.Values{"days": {"1"}}.Encode(), nil)

	m.serveLogChainRequests(c)

	if w.Code == 0 || w.Code == 200 {
		t.Fatalf("prodDB 为 nil 时不应返回成功: code=%d body=%s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "生产库未连接") {
		t.Errorf("错误信息应说明生产库未连接: %s", w.Body.String())
	}
}

func TestServeLogChainSuccessfulPageTiming(t *testing.T) {
	at := time.Date(2026, 9, 8, 12, 0, 0, 0, cstLocation).Unix()
	m := newLogChainExecMonitor(t, []logChainSeedRow{
		{ID: 1, CreatedAt: at, Type: 5, UserID: 7, RequestID: "older-error"},
		{ID: 2, CreatedAt: at, Type: 2, UserID: 7, ChannelID: 7, IsStream: 1, RequestID: "timeout",
			Other: `{"attempt_id":"a","error_source":"upstream","failure_stage":"await_response_headers","transport_error":"response_header_timeout","stream_status":{"end_reason":"timeout"}}`},
		{ID: 3, CreatedAt: at, Type: 2, UserID: 7, ChannelID: 7, IsStream: 1, RequestID: "cancel",
			Quota: 2, CompletionTokens: 3, Other: `{"attempt_id":"b","cancel_source":"client","stream_status":{"end_reason":"eof"}}`},
	})
	const base = "/logchain/requests?from=2026-09-08&to=2026-09-08&limit=1"
	for _, tc := range []struct {
		name, query, variant  string
		id                    int64
		responsibility        IncidentResponsibility
		more                  bool
		attributed, refreshed int
	}{
		{"default with lookahead", "&anomaly=err_anom", "response_header_timeout", 2, RespUpstream, true, 0, 1},
		{"untagged explicit cancel", "&request_id=cancel", "client_cancel", 3, RespClient, false, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodGet, base+tc.query, nil)
			m.serveLogChainRequests(c)
			var page struct {
				Rows    []LogChainRow
				HasMore bool  `json:"has_more"`
				NextID  int64 `json:"next_before_id"`
				NextAt  int64 `json:"next_before_ts"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil || w.Code != http.StatusOK || len(page.Rows) != 1 || page.HasMore != tc.more {
				t.Fatalf("status=%d rows=%d has_more=%t err=%v", w.Code, len(page.Rows), page.HasMore, err)
			}
			row := page.Rows[0]
			if row.ID != tc.id || page.HasMore && (page.NextID != row.ID || page.NextAt != row.CreatedAt) ||
				!page.HasMore && (page.NextID != 0 || page.NextAt != 0) {
				t.Fatalf("row=%d cursor=(%d,%d)", row.ID, page.NextAt, page.NextID)
			}
			if row.Diagnosis == nil || !row.Diagnosis.CauseKnown || row.FaultEvidence == nil || row.FaultEvidence.Variant != tc.variant ||
				row.FaultEvidence.Responsibility != tc.responsibility || row.Diagnosis.ResponsibilityCode != string(tc.responsibility) ||
				row.FaultReason == "" || row.FaultReason != row.Diagnosis.Reason || row.FaultReason != row.FaultEvidence.Reason {
				t.Fatal("returned row lost its source diagnosis or responsibility")
			}
			if (len(row.AnomalyTags) > 0) != (tc.refreshed > 0) || row.FaultEvidence.GovernanceEligible != (tc.responsibility == RespUpstream) {
				t.Fatal("row eligibility or governance projection changed")
			}
			checkLogChainPageTiming(t, w.Header().Get("Server-Timing"), tc.attributed, tc.refreshed)
		})
	}

	// Non-HTTP source consumers receive an attributed row directly.
	rows, more, err := m.queryLogChain(t.Context(), logChainScope{FromTs: at, ToTs: at + 1, Limit: 1, Anomaly: anomalyErrAnom}, nil)
	if err != nil || !more || len(rows) != 1 || rows[0].ID != 2 || rows[0].Diagnosis == nil || !rows[0].Diagnosis.CauseKnown ||
		rows[0].FaultEvidence == nil || rows[0].FaultEvidence.Responsibility != RespUpstream || !rows[0].FaultEvidence.GovernanceEligible {
		t.Fatalf("direct query lost its source verdict or page boundary, more=%t rows=%d err=%v", more, len(rows), err)
	}

	// Exercise the deferred reader with an untagged row in its input. The
	// normal err_anom SQL filter excludes this cancellation from its page.
	timing := new(logChainListTiming)
	ctx := context.WithValue(t.Context(), logChainListTimingKey{}, timing)
	rows, more, err = m.queryLogChain(ctx, logChainScope{FromTs: at, ToTs: at + 1, Limit: 1, deferListFaultRefresh: true}, nil)
	if err != nil || !more || len(rows) != 1 || rows[0].ID != 3 || timing.attributedRows != 1 || logChainRefreshFaults(rows) != 0 ||
		rows[0].Diagnosis == nil || rows[0].Diagnosis.Variant != "client_cancel" || rows[0].Diagnosis.ResponsibilityCode != string(RespClient) {
		t.Fatalf("deferred reader lost the untagged cancellation or attributed the lookahead, more=%t source rows=%d err=%v", more, timing.attributedRows, err)
	}
}

func checkLogChainPageTiming(t *testing.T, header string, attributed, refreshed int) {
	t.Helper()
	names := []string{"gate", "connection", "execute", "receive", "decode", "attribution", "row_attribution", "enrichment", "fault_refresh", "saved_diagnosis"}
	parts := strings.Split(header, ",")
	if len(parts) != len(names) {
		t.Fatalf("got %d timing metrics, want %d", len(parts), len(names))
	}
	durations := map[string]time.Duration{}
	for i, part := range parts {
		name, params, ok := strings.Cut(strings.TrimSpace(part), ";dur=")
		value, desc, hasDesc := strings.Cut(params, ";desc=")
		d, err := time.ParseDuration(value + "ms")
		if !ok || name != names[i] || err != nil || d < 0 {
			t.Fatalf("invalid timing metric %q", part)
		}
		durations[name] = d
		switch name {
		case "row_attribution", "fault_refresh":
			count := attributed
			if name == "fault_refresh" {
				count = refreshed
			}
			if !hasDesc || desc != strconv.Quote(strconv.Itoa(count)+" rows") {
				t.Fatalf("%s actual row count = %q, want %d", name, desc, count)
			}
		default:
			if hasDesc {
				t.Fatalf("unexpected timing description for %s", name)
			}
		}
	}
	sum := durations["row_attribution"] + durations["enrichment"] + durations["fault_refresh"] + durations["saved_diagnosis"]
	// Four components and the total are each rounded to a microsecond in the header.
	if (durations["attribution"] - sum).Abs() > 2*time.Microsecond {
		t.Fatalf("attribution=%s but disjoint stages sum to %s", durations["attribution"], sum)
	}
}
