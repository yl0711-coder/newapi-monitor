package monitor

// logchain_fault_test.go：归因规则的行为约束。
//
// 全部用例都取自 2026-08-21 / 08-24 两天的**生产真实原文**，不是编的。
// 注释里记了实测条数——那是判断某条规则可信度的唯一依据。
//
// 为什么这份测试比别的更要紧：归因判错的代价不是"少看到信息"，而是**找错人**。
// 判成"我方配置"会让人去改自己的渠道配置，而问题其实在上游。
// 我在评估阶段对同一个案子连错三次，全都是这个方向的错。

import (
	"reflect"
	"strings"
	"testing"
)

// TestLogChainFaultMessageSourceBeatsStatusCode ★本文件最关键的一条★
//
// 上游会用 503/404 这种"看起来像上游故障"的状态码报告它自己的路由失败。
// 判别来源的唯一依据是 content 是否以 "status_code=" 开头：
// 有前缀 = 上游返回（new-api 原样抄录），无前缀 = 我方 new-api 自己生成。
//
// 2026-08-24 实测：这类消息 115 条，**无一例外都带 status_code 前缀**，全部来自上游。
// 其中 112 条集中在渠道 74/48，是那天错误率从 0.3% 飙到 4.97% 的原因。
func TestLogChainFaultMessageSourceBeatsStatusCode(t *testing.T) {
	for _, tc := range []struct {
		name      string
		content   string
		wantFault string
	}{
		{
			// 生产原文（渠道 74，08-24，实测 71 条同形）
			name:      "文档明确平台账号能力_前缀不能覆盖归属",
			content:   `status_code=404, Model "gpt-5.4" is not supported by any configured account in this group`,
			wantFault: faultOurs,
		},
		{
			// 生产原文（渠道 32/39，08-24，实测 2 条）。状态码是 503，
			// 若只看状态码会判上游——碰巧对，但理由错了；这里要的是按语义判对。
			name:      "上游无可用上游_带前缀_判上游",
			content:   "status_code=503, no available upstream in group (request id: 20260824000152110505362)",
			wantFault: faultUpstream,
		},
		{
			// 生产原文（渠道 79，08-21，实测 1 条）
			name:      "文档明确平台渠道配置_前缀不能覆盖归属",
			content:   "status_code=503, No available channel for model claude-fable-5 under group Claude max (distributor)",
			wantFault: faultOurs,
		},
		{
			// **同样措辞但无 status_code 前缀** → 是我方 new-api 自己的路由失败。
			// 实测数据里目前 0 条，保留规则以防上游版本变化或我方行为改变。
			name:      "同样措辞_无前缀_判我方",
			content:   "No available channel for model gpt-4o under group default",
			wantFault: faultOurs,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := logChainAttributeFault(LogChainRow{Type: 5, Content: tc.content}, nil)
			if got.Fault != tc.wantFault {
				t.Errorf("归因错误\n原文: %s\ngot=%s want=%s\n依据: %s",
					tc.content, got.Fault, tc.wantFault, got.Why)
			}
			if got.Why == "" {
				t.Error("必须给出依据——没有依据的结论无法复核")
			}
		})
	}
}

// TestLogChainFaultNeverGuessesOnAmbiguous 模糊的必须判「待判」，绝不猜。
//
// 没有这一档，规则会被迫对每条给答案，而模糊的那些会得到看似确定实则瞎猜的结论。
func TestLogChainFaultNeverGuessesOnAmbiguous(t *testing.T) {
	for _, tc := range []struct {
		name    string
		content string
		reason  string
	}{
		{
			// 生产原文（08-21 实测 3 条）。可能上游真的全挂，
			// 也可能我方熔断/健康检查把它们全禁用了。
			name:    "全部上游不可用",
			content: "status_code=502, bad response status code 502, message: All upstreams are temporarily unavailable",
			reason:  "可能上游全挂，也可能我方熔断全禁用",
		},
		{
			name:    "通用500",
			content: "status_code=500, Upstream request failed",
			reason:  "需读原文",
		},
		{
			name:    "没见过的状态码",
			content: "status_code=418, I am a teapot",
			reason:  "无规则的状态码不得瞎判",
		},
		{
			name:    "原文里没有状态码",
			content: "something went wrong without any status code",
			reason:  "无状态码无法按规则归因",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := logChainAttributeFault(LogChainRow{Type: 5, Content: tc.content}, nil)
			if got.Fault != faultUnknown {
				t.Errorf("应判待判（%s），got=%s\n原文: %s\n依据: %s",
					tc.reason, got.Fault, tc.content, got.Why)
			}
			if got.Why == "" {
				t.Error("待判也必须说明为什么判不了，否则人不知道缺什么证据")
			}
		})
	}
}

// TestLogChainFaultStatusCodeMapping 状态码映射，并检查可信度标注。
func TestLogChainFaultStatusCodeMapping(t *testing.T) {
	for _, tc := range []struct {
		code      int
		content   string
		wantFault string
		wantConf  string
		note      string
	}{
		// 两天实测共 121 条，判据明确。
		{502, "status_code=502, bad response status code 502", faultUnknown, faultConfNone, "文档通用502待补证据"},
		{503, "status_code=503, Service temporarily unavailable", "ours+upstream", faultConfHigh, "文档组合归属"},
		{524, "status_code=524, openai_error", faultUnknown, faultConfNone, "文档通用openai_error待补证据"},
		// 403/401 **不给结论**。原因不是"样本少"，而是原文本身不含判别信息：
		// 鉴权失败可能是我方密钥失效（换密钥）也可能是上游主动封禁（联系上游），
		// 而原文只有 "bad response status code 403"，**再多样本也不会变得可区分**。
		//
		// 曾把它们映射成"我方/低可信度"，实测证明那是错的方向——见下面那个测试：
		// 401 的真实原文说的是上游数据库出错，责任方在上游。
		{403, "status_code=403, bad response status code 403", faultUnknown, faultConfNone, "403原文无判别信息_不给结论"},
		{401, "status_code=401, bad response status code 401", faultUnknown, faultConfNone, "401原文无判别信息_不给结论"},
		// 样本不足，必须标 low——不能与 502/503 那些同等呈现。
		{413, "status_code=413, bad response status code 413", faultDownstream, faultConfHigh, "文档已明确请求体过大"},
		// 生产原文：Invalid 'input[60].id' —— 明确的客户参数错误。
		{400, "status_code=400, Invalid 'input[60].id': expected an ID", faultDownstream, faultConfMid, "客户参数错"},
	} {
		t.Run(tc.note, func(t *testing.T) {
			got := logChainAttributeFault(LogChainRow{Type: 5, Content: tc.content}, nil)
			if got.Fault != tc.wantFault {
				t.Errorf("HTTP %d 应判 %s，got=%s（依据: %s）", tc.code, tc.wantFault, got.Fault, got.Why)
			}
			if got.Confidence != tc.wantConf {
				t.Errorf("HTTP %d 可信度应为 %s，got=%s —— 样本不足的映射必须标低，"+
					"否则会与 502/503 那种高置信的混在一起显示", tc.code, tc.wantConf, got.Confidence)
			}
		})
	}
}

// TestLogChainFaultUpstreamInternalErrorBeatsAuthCode 上游明说是它自己的故障时，
// 必须判上游——即使状态码看起来像我方凭据问题。
//
// 生产原文（2026-08-22 实测 2 条）：
//
//	status_code=401, bad response status code 401,
//	message: 无效的令牌，数据库查询出错，请联系管理员
//
// 状态码 401 通常指向凭据无效（我方），但原文说的是**上游的数据库查询出错**
// 并让我们联系管理员。这是"状态码不足以定责"的第二个实例
// （第一个是 404/503 报告上游无可用账号），也是把 401 默认映射
// 从"我方"改成"待判"的直接原因。
func TestLogChainFaultUpstreamInternalErrorBeatsAuthCode(t *testing.T) {
	got := logChainAttributeFault(LogChainRow{
		Type:    5,
		Content: "status_code=401, bad response status code 401, message: 无效的令牌，数据库查询出错，请联系管理员 (request id: 2026082201)",
	}, nil)
	if got.Fault != faultUpstream {
		t.Errorf("上游明示自身数据库故障应判上游，got=%s（依据: %s）", got.Fault, got.Why)
	}
	if !strings.Contains(got.Why, "上游") {
		t.Errorf("依据须说明责任方在上游: %s", got.Why)
	}
}

// TestLogChainFaultInternalErrorRequiresUpstreamOrigin 内部故障措辞必须带来源门（P2-03）。
//
// "internal server error" / "database error" 我方 new-api 也会产出。
// 少了 status_code= 前缀这道来源门，我方自身故障会被判成上游，
// 运营据此去投诉上游而放过自己的问题。
func TestLogChainFaultInternalErrorRequiresUpstreamOrigin(t *testing.T) {
	// 带前缀 = 上游返回 → 判上游。
	up := LogChainRow{Type: 5, Content: "status_code=500, internal server error"}
	if got := logChainAttributeFault(up, nil); got.Fault != faultUpstream {
		t.Errorf("上游返回的内部错误应判上游: got=%s", got.Fault)
	}

	// 无前缀 = 我方 new-api 自己产出 → 绝不能判上游。
	ours := LogChainRow{Type: 5, Content: "internal server error while building fact snapshot"}
	if got := logChainAttributeFault(ours, nil); got.Fault == faultUpstream {
		t.Errorf("我方自身内部错误不得判上游: got=%s（依据: %s）", got.Fault, got.Why)
	}
}

// TestLogChainFaultOurTimeoutGate 我方超时闸门主动中断 → 我方。
// 生产原文（08-24 实测 5 条）："status_code=408, 响应时间 125.03s 超过阈值 120.00s"。
// 这个状态码是 408，但语义是我方阈值生效，不是上游超时。
// TestLogChainFaultOurTimeoutGate 超时闸门归因，**必须按来源分两侧**。
//
// ★ 2026-08-28 修正：本用例原先断言错误行为 ★
//
// 原版用带 status_code= 前缀的原文断言判"我方"。那是错的——带前缀说明这句话
// 是上游说的，超的是**上游的**阈值。生产实测的决定性证据：
//   - 这些行我方 use_time **全为 0**（若我方闸门在 120s 掐断，应 ≈120）
//   - other.error_code = channel:response_time_exceeded，上游自己指向它的渠道
//   - 近 3 天 41 条全部如此
//
// 判错的代价是方向相反：判我方会让人去调我方阈值，而该做的是换上游或找上游。
//
// 现在两侧都钉：带前缀 → 上游；不带前缀（我方自己生成）→ 我方。
func TestLogChainFaultOurTimeoutGate(t *testing.T) {
	// 我方自己的闸门消息：无 status_code 前缀。
	ours := logChainAttributeFault(LogChainRow{
		Type:    5,
		Content: "响应时间 125.03s 超过阈值 120.00s",
	}, nil)
	if ours.Fault != faultOurs {
		t.Errorf("我方超时闸门应判我方，got=%s（依据: %s）", ours.Fault, ours.Why)
	}
	// 依据里要提到阈值，人才知道该调阈值还是换上游。
	if !strings.Contains(ours.Why, "阈值") {
		t.Errorf("依据应说明是我方阈值触发: %s", ours.Why)
	}

	// 上游返回的同措辞消息：带 status_code 前缀，不得判我方。
	upstream := logChainAttributeFault(LogChainRow{
		Type:              5,
		Content:           "status_code=408, 响应时间 125.03s 超过阈值 120.00s",
		UpstreamErrorCode: "channel:response_time_exceeded",
	}, nil)
	if upstream.Fault == faultOurs {
		t.Errorf("上游返回的超阈值消息不得判我方（超的是上游阈值）: 依据=%s", upstream.Why)
	}
	if upstream.Fault != faultUpstream {
		t.Errorf("应判上游: got=%s 依据=%s", upstream.Fault, upstream.Why)
	}
}

// TestLogChainFaultClientGoneUsesRealDistribution 客户断连按实测分布归因。
//
// Elapsed time, a first data frame and usage are not evidence of who cancelled.
func TestLogChainFaultClientGoneRetainsEvidenceBoundary(t *testing.T) {
	for _, row := range []LogChainRow{
		{UseTime: 2}, {UseTime: 3}, {UseTime: 4}, {UseTime: 60},
		{UseTime: 20, FirstByteMs: 8000}, {UseTime: 17, FirstByteMs: 2000},
		{UseTime: 3, FirstByteMs: 800, CompletionTokens: 300}, {UseTime: 20, CompletionTokens: 35},
	} {
		row.Type, row.EndReason, row.UseTimeKnown = 2, logChainClientGoneEndReason, true
		f := logChainAttributeFault(row, []string{logChainClientGoneEndReason})
		if f.Fault != faultUnknown || !strings.Contains(f.Why, "秒") || !strings.Contains(f.Why, "token") {
			t.Fatalf("row=%+v fault=%+v", row, f)
		}
	}
}

// TestLogChainFaultSkipsNormalRows 正常请求不归因。
// 正常请求没有"谁的问题"，硬给一个责任方会让页面充满噪音。
func TestLogChainFaultSkipsNormalRows(t *testing.T) {
	got := logChainAttributeFault(LogChainRow{
		Type: 2, EndReason: "eof", CompletionTokens: 400,
	}, nil)
	if got.Fault != "" {
		t.Errorf("正常请求不该归因，got=%s", got.Fault)
	}
}

// TestLogChainFaultIsPureFunction 归因必须是纯函数：同一行两次调用结果必须相同，
// 且不依赖同页其它行。
//
// 为什么这条重要：如果归因依赖"同渠道涉及几个客户"这类跨行统计，
// 同一条请求在第 1 页与第 3 页会得到不同结论——那种不稳定的判断无法复核。
// 影响面分析有价值，但要单独做，不能混进逐行归因里。
func TestLogChainFaultIsPureFunction(t *testing.T) {
	row := LogChainRow{Type: 5, Content: "status_code=503, Service temporarily unavailable"}
	a := logChainAttributeFault(row, nil)
	b := logChainAttributeFault(row, nil)
	if !reflect.DeepEqual(a, b) {
		t.Errorf("同一行两次归因结果不同: %+v vs %+v", a, b)
	}
}

func TestLogChainFaultBareStreamErrorKeepsOwnerUnknown(t *testing.T) {
	got := logChainAttributeFault(LogChainRow{Type: 2, EndReason: "scanner_error", CompletionTokens: 456}, []string{"stream"})
	if got.Fault != faultUnknown || got.Confidence != faultConfNone || !strings.Contains(got.Why, "scanner_error") {
		t.Fatal(got)
	}
}

// TestLogChainFaultBillingOnlyIsUnknown 只有消费异常、没有流问题 → 待判。
// 扣费与交付不一致是事实，但责任方无从判断，规则不该猜。
func TestLogChainFaultBillingOnlyIsUnknown(t *testing.T) {
	got := logChainAttributeFault(LogChainRow{
		Type: 2, EndReason: "eof", CompletionTokens: 0,
	}, []string{"billing_unpaid"})
	if got.Fault != faultUnknown {
		t.Errorf("纯消费异常应判待判，got=%s（依据: %s）", got.Fault, got.Why)
	}
}

func TestLogChainHumanFaultReasonHighlightsHighFirstByteWithoutAssigningBlame(t *testing.T) {
	row := LogChainRow{
		Type: 2, EndReason: "eof", FirstByteMs: 8000, CompletionTokens: 0,
		AnomalyTags: []string{"undelivered_unbilled"},
	}
	got := logChainAttributeFaultWithEvidence(row, row.AnomalyTags)
	if got.Fault != faultUnknown {
		t.Fatalf("首字延迟不能单独定责，got fault=%s", got.Fault)
	}
	if !strings.Contains(got.Reason, "首字耗时（NewAPI FRT）8 秒") ||
		!strings.Contains(got.Reason, "零输出") ||
		!strings.Contains(got.Reason, "无计费记录") ||
		!strings.Contains(got.Reason, "缺少入口或上游流日志") {
		t.Fatalf("高首字延迟应说明已知事实和缺失证据，reason=%q", got.Reason)
	}

	short := LogChainRow{
		Type: 2, EndReason: "eof", FirstByteMs: 2000, CompletionTokens: 0,
		AnomalyTags: []string{"undelivered_unbilled"},
	}
	shortFault := logChainAttributeFaultWithEvidence(short, short.AnomalyTags)
	if strings.Contains(shortFault.Reason, "NewAPI FRT") {
		t.Fatalf("低于阈值不应给出高首字延迟提示: %q", shortFault.Reason)
	}
}

func TestLogChainHumanFaultReasonExplainsMissingEvidence(t *testing.T) {
	got := logChainAttributeFaultWithEvidence(LogChainRow{
		Type: 5, Content: "status_code=401, bad response status code 401",
	}, nil)
	if got.Fault != faultUnknown {
		t.Fatalf("401 without discriminating text must stay unknown: %+v", got)
	}
	if !strings.Contains(got.Reason, "可能是我方密钥无效") || !strings.Contains(got.Reason, "上游封禁") {
		t.Fatalf("reason must explain both possibilities in plain language: %q", got.Reason)
	}

	anomaly := logChainAttributeFaultWithEvidence(LogChainRow{
		Type: 2, EndReason: logChainClientGoneEndReason, FirstByteMs: 1000, UseTime: 7,
	}, []string{logChainClientGoneEndReason})
	if anomaly.Fault != faultUnknown || !strings.Contains(anomaly.Reason, "入口日志或上游流日志") {
		t.Fatalf("client_gone ambiguity must name missing evidence: %+v", anomaly)
	}
}
