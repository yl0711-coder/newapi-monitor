package monitor

import (
	"encoding/json"
	"strconv"
	"strings"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

// portalHKTexts are the official Chinese translations (new-api v1.0.0-rc.52,
// web/src/i18n/locales/zh.json) of the English log text that site stores.
var portalHKTexts = map[string]string{
	"Online top-up succeeded, amount added: {{quota}}, payment amount: {{amount}}":                               "在线充值成功，充值额度: {{quota}}，支付金额: {{amount}}",
	"Administrator completed the order, amount added: {{quota}}, payment amount: {{amount}}":                     "管理员补单成功，充值额度: {{quota}}，支付金额: {{amount}}",
	"{{provider}} top-up succeeded, amount added: {{quota}}, payment amount: {{amount}}":                         "{{provider}} 充值成功，充值额度: {{quota}}，支付金额: {{amount}}",
	"Topped up {{quota}} with a redemption code, code ID {{id}}":                                                 "通过兑换码充值 {{quota}}，兑换码ID {{id}}",
	"Subscription purchased, plan: {{plan}}, payment amount: {{amount}}, payment method: {{method}}":             "订阅购买成功，套餐: {{plan}}，支付金额: {{amount}}，支付方式: {{method}}",
	"Subscription purchased with balance, plan: {{plan}}, payment amount: {{amount}}, quota deducted: {{quota}}": "使用余额购买订阅成功，套餐: {{plan}}，支付金额: {{amount}}，扣除额度: {{quota}}",
	"New user sign-up bonus {{quota}}":                                                                           "新用户注册赠送 {{quota}}",
	"Invitation code bonus {{quota}}":                                                                            "使用邀请码赠送 {{quota}}",
	"Bonus for inviting a user {{quota}}":                                                                        "邀请用户赠送 {{quota}}",
	"Daily check-in, received {{quota}}":                                                                         "用户签到，获得额度 {{quota}}",
	"Upstream returned no usage":                                                                                 "上游无计费信息",
	"Possibly an upstream timeout":                                                                               "可能是上游超时",
	"{{name}} called {{count}} times, cost {{quota}}":                                                            "{{name}} 调用 {{count}} 次，调用花费 {{quota}}",
	"Audio input cost {{quota}}":                                                                                 "音频输入花费 {{quota}}",
	"Model {{model}}":                                                                                            "模型 {{model}}",
	"Violation fee charged":                                                                                      "已收取违规费用",
	"Action {{action}}":                                                                                          "操作 {{action}}",
	"Billed per request":                                                                                         "按次计费",
	"Billing parameters: {{params}}":                                                                             "计算参数：{{params}}",
	"Model price {{model_price}}, group ratio {{group_ratio}}":                                                   "模型价格 {{model_price}}，分组倍率 {{group_ratio}}",
	"Model fixed price {{model_price}}, group ratio {{group_ratio}}, action {{action}}":                          "模型固定价格 {{model_price}}，分组倍率 {{group_ratio}}，操作 {{action}}",
	"Upstream returned no usage, so nothing was charged (possibly an upstream timeout)":                          "上游没有返回计费信息，无法扣费（可能是上游超时）",
	"Model ratio {{model_ratio}}, completion ratio {{completion_ratio}}, audio ratio {{audio_ratio}}, audio completion ratio {{audio_completion_ratio}}, group ratio {{group_ratio}}": "模型倍率 {{model_ratio}}，补全倍率 {{completion_ratio}}，音频倍率 {{audio_ratio}}，音频补全倍率 {{audio_completion_ratio}}，分组倍率 {{group_ratio}}",
}

var portalHKActions = map[string]string{
	"user.quota_add":      "增加用户额度 {{quota}}",
	"user.quota_subtract": "减少用户额度 {{quota}}",
	"user.quota_override": "覆盖用户额度，从 {{from}} 改为 {{to}}",
}

// portalHKFill reports false when a value is missing.
func portalHKFill(text string, params map[string]json.RawMessage) (string, bool) {
	var pairs []string
	for _, piece := range strings.Split(text, "{{")[1:] {
		name, _, _ := strings.Cut(piece, "}}")
		var value string
		quota := name == "quota" || name == "from" || name == "to"
		if n, ok := simpleJSONInt(params[name]); ok && quota {
			value = fmtPriceUSD(float64(n) / quotaPerUSD) // an amount in the source's own unit
		} else if raw := params[name]; len(raw) == 0 || string(raw) == "null" {
			return "", false
		} else if json.Unmarshal(raw, &value) != nil {
			value = string(raw) // a number
		}
		value = strings.ReplaceAll(value, "＄", "$")
		if amount, ok := strings.CutPrefix(value, "$"); ok && quota {
			if v, err := strconv.ParseFloat(amount, 64); err == nil {
				value = fmtPriceUSD(v)
			}
		}
		pairs = append(pairs, "{{"+name+"}}", value)
	}
	return strings.NewReplacer(pairs...).Replace(text), true
}

// portalHKText gives the log text in Chinese. An unknown top-up or system text
// becomes empty rather than untranslated; other text is kept.
func portalHKText(r siteusage.MemberLog) string {
	fallback := r.Content
	if r.Type == 1 || r.Type == 4 {
		fallback = ""
	}
	var other struct {
		Op struct {
			Action string                     `json:"action"`
			Params map[string]json.RawMessage `json:"params"`
		} `json:"op"`
		Parts []struct {
			Key    string                     `json:"key"`
			Params map[string]json.RawMessage `json:"params"`
		} `json:"content_parts"`
	}
	if json.Unmarshal([]byte(r.Other), &other) != nil {
		return fallback
	}
	if text := portalHKActions[other.Op.Action]; text != "" && r.Type == 1 {
		if text, ok := portalHKFill(text, other.Op.Params); ok {
			return text
		}
		return fallback
	}
	var out []string
	for _, p := range other.Parts {
		text, ok := portalHKTexts[p.Key]
		if ok {
			text, ok = portalHKFill(text, p.Params)
		}
		if !ok {
			return fallback
		}
		out = append(out, text)
	}
	if len(out) == 0 {
		return fallback
	}
	return strings.Join(out, "，")
}
