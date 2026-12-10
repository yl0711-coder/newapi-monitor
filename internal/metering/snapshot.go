package metering

import (
	"encoding/json"
	"math"
	"math/big"
	"regexp"
	"slices"
	"strings"
)

// Snapshot contains only approved metadata and numeric source operands. It is
// the replay input kept with a finding after ordinary observations expire.
type Snapshot struct {
	LayoutVersion string           `json:"layout_version"`
	Semantic      string           `json:"semantic"`
	Path          string           `json:"path,omitempty"`
	Protocol      string           `json:"protocol,omitempty"`
	MappedModel   string           `json:"mapped_model,omitempty"`
	ConfigVersion string           `json:"config_version,omitempty"`
	BillingSource string           `json:"billing_source,omitempty"`
	Mode          string           `json:"mode,omitempty"`
	Total         *int64           `json:"total"`
	Fresh         *int64           `json:"fresh"`
	Read          *int64           `json:"read"`
	Write         *int64           `json:"write"`
	Output        *int64           `json:"output"`
	QuotaPerUnit  *int64           `json:"quota_per_unit,omitempty"`
	Fields        map[string]Field `json:"fields"`
	FormatErrors  []string         `json:"format_errors,omitempty"`
	Gaps          []string         `json:"gaps,omitempty"`
	PriceBlock    string           `json:"price_block,omitempty"`
	Tiers         []Tier           `json:"tiers,omitempty"`
	MatchedTier   int              `json:"matched_tier,omitempty"`
}

// Tier contains only the finite numeric projection of an independently
// validated tier expression. Labels, expressions and arbitrary source strings
// never enter the finding.
type Tier struct {
	Op        string            `json:"op,omitempty"`
	Threshold string            `json:"threshold,omitempty"`
	Rates     map[string]string `json:"rates"`
}

var modelLabel = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$`)

func safeLabel(v string) bool {
	low := strings.ToLower(v)
	if !modelLabel.MatchString(v) || strings.Contains(v, "://") {
		return false
	}
	for _, prefix := range []string{"sk-", "rk-", "pk-", "sess-", "token-", "bearer", "eyj"} {
		if strings.HasPrefix(low, prefix) {
			return false
		}
	}
	for _, part := range []string{"authorization", "api_key", "apikey", "access_token", "secret"} {
		if strings.Contains(low, part) {
			return false
		}
	}
	return true
}
func enum(values ...string) func(string) bool {
	return func(v string) bool { return slices.Contains(values, v) }
}
func ptr(v int64) *int64 { return &v }
func addCounts(a, b int64) (int64, bool) {
	if a < 0 || b < 0 || a > math.MaxInt64-b {
		return 0, false
	}
	return a + b, true
}
func rat(v int64) *big.Rat { return big.NewRat(v, 1) }
func value(f Field) *big.Rat {
	if f.State != "valid" {
		return nil
	}
	r, ok := new(big.Rat).SetString(f.Value)
	if !ok {
		return nil
	}
	return r
}
func activeExtras(o map[string]json.RawMessage) bool {
	for _, k := range strings.Fields("request_rules other_ratios violation_fee_code quota_saturation task_id tool_surcharges audio_input audio_output text_input text_output image_output web_search_call_count file_search_call_count audio_input_token_count image_generation_call_count web_search_price file_search_price audio_input_price image_generation_call_price subscription_id subscription_plan_id subscription_pre_consumed subscription_post_delta subscription_consumed subscription_remain subscription_total subscription_used pre_consume_quota fallback_quota") {
		if _, ok := o[k]; ok {
			return true
		}
	}
	for _, k := range strings.Fields("image audio ws is_task web_search file_search image_generation_call audio_input_seperate_price") { //nolint:misspell // Upstream JSON compatibility.
		if raw, ok := o[k]; ok && Boolean(raw).Value != "false" {
			return true
		}
	}
	if raw, ok := o["admin_info"]; ok {
		var admin map[string]json.RawMessage
		if json.Unmarshal(raw, &admin) != nil || admin == nil {
			return true
		}
		if _, ok := admin["quota_saturation"]; ok {
			return true
		}
	}
	return false
}
func Normalize(prompt, completion, other json.RawMessage) Snapshot {
	s := Snapshot{LayoutVersion: "newapi-text-v1", Fields: make(map[string]Field)}
	s.Fields["prompt_tokens"] = Number(prompt, true, true)
	s.Fields["completion_tokens"] = Number(completion, true, true)
	// The SQL column is read as raw JSON object text. Missing and malformed
	// input leave the two independent source columns available for inspection.
	var o map[string]json.RawMessage
	if len(other) == 0 || string(other) == "null" {
		s.Gaps = append(s.Gaps, "other_missing")
	} else {
		var err error
		o, err = Object(other, 64<<10, 16)
		if err != nil {
			s.FormatErrors = append(s.FormatErrors, "other_"+err.Error())
		}
	}
	for _, k := range strings.Fields("cache_tokens cache_creation_tokens cache_creation_tokens_5m cache_creation_tokens_1h quota_per_unit") {
		s.Fields[k] = Number(o[k], true, true)
	}
	for _, pair := range [][2]string{{"cache_creation_tokens", "cache_write_tokens"}, {"cache_creation_tokens_5m", "cache_creation_5m_tokens"}, {"cache_creation_tokens_1h", "cache_creation_1h_tokens"}, {"cache_creation_ratio_5m", "cache_creation_5m_ratio"}, {"cache_creation_ratio_1h", "cache_creation_1h_ratio"}} {
		if raw, ok := o[pair[1]]; ok {
			integer := !strings.Contains(pair[0], "ratio")
			alias := Number(raw, integer, true)
			s.Fields[pair[1]] = alias
			if _, exists := o[pair[0]]; !exists {
				o[pair[0]] = raw
			} else if primary := Number(o[pair[0]], integer, true); primary.State != alias.State || primary.Value != alias.Value {
				s.FormatErrors = append(s.FormatErrors, pair[0]+"_conflict")
			}
			s.Fields[pair[0]] = Number(o[pair[0]], integer, true)
		}
	}
	for _, k := range strings.Fields("model_ratio group_ratio completion_ratio cache_ratio cache_creation_ratio cache_creation_ratio_5m cache_creation_ratio_1h model_price user_group_ratio") {
		s.Fields[k] = Number(o[k], false, true)
	}
	// Provider credits and signed diagnostic deltas have independent units.
	// They are evidence only and are excluded from input and quota arithmetic.
	for _, k := range []string{"credit_usage", "kiro_credits"} {
		s.Fields[k] = Number(o[k], false, true)
	}
	for _, k := range []string{"kiro_actual_input_tokens", "kiro_billable_input_tokens", "kiro_excluded_input_tokens"} {
		s.Fields[k] = Number(o[k], true, k != "kiro_excluded_input_tokens")
	}
	s.Fields["credit_unit"] = Text(o["credit_unit"], enum("credit", "credits"))
	s.Fields["usage_semantic"] = Text(o["usage_semantic"], enum("anthropic", "openai"))
	s.Fields["billing_source"] = Text(o["billing_source"], enum("wallet", "subscription"))
	s.Fields["request_path"] = Text(o["request_path"], enum("/v1/messages", "/v1/chat/completions", "/v1/responses"))
	s.Fields["billing_mode"] = Text(o["billing_mode"], enum("token", "ratio", "tiered_expr", "per_request"))
	s.Fields["is_model_mapped"] = Boolean(o["is_model_mapped"])
	s.Fields["claude"] = Boolean(o["claude"])
	s.Fields["upstream_model_name"] = Text(o["upstream_model_name"], safeLabel)
	s.Fields["config_version"] = Text(o["config_version"], safeLabel)
	s.Semantic = s.Fields["usage_semantic"].Value
	s.BillingSource = s.Fields["billing_source"].Value
	s.Path = s.Fields["request_path"].Value
	s.MappedModel = s.Fields["upstream_model_name"].Value
	s.ConfigVersion = s.Fields["config_version"].Value
	s.QuotaPerUnit = s.Fields["quota_per_unit"].Int64()
	if s.QuotaPerUnit != nil && *s.QuotaPerUnit <= 0 {
		s.QuotaPerUnit = nil
	}
	switch s.Path {
	case "/v1/messages":
		s.Protocol = "messages"
	case "/v1/chat/completions":
		s.Protocol = "chat_completions"
	case "/v1/responses":
		s.Protocol = "responses"
	}
	if activeExtras(o) {
		s.PriceBlock = "additional_billing_or_nontext"
	}
	s.Mode = s.Fields["billing_mode"].Value
	price := s.Fields["model_price"]
	if s.Mode == "" && s.Fields["billing_mode"].State == "missing" && price.State == "sentinel" && price.Reason == "minus_one" {
		s.Mode = "ratio"
	}
	if s.Mode == "token" {
		s.Mode = "ratio"
	}
	if s.Mode == "ratio" && price.State != "missing" && !(price.State == "sentinel" && price.Reason == "minus_one") {
		s.PriceBlock = "conflicting_price_mode"
	}
	s.Output = s.Fields["completion_tokens"].Int64()
	s.Read = s.Fields["cache_tokens"].Int64()
	s.Write = s.Fields["cache_creation_tokens"].Int64()
	s.normalizeCounts()
	if s.Semantic == "" {
		s.Gaps = append(s.Gaps, "usage_semantic_unknown")
	}
	if s.Total == nil {
		s.Gaps = append(s.Gaps, "total_input_unavailable")
	}
	if s.Output == nil {
		s.Gaps = append(s.Gaps, "output_unavailable")
	}
	slices.Sort(s.FormatErrors)
	// Sparse storage matters for every normal observation retained over a
	// week. An absent key has Field.State=missing via field(); explicit null,
	// zero, invalid inputs and sentinels are never dropped.
	for key, field := range s.Fields {
		if field.State == "missing" {
			delete(s.Fields, key)
		}
	}
	return s
}
func (s *Snapshot) normalizeCounts() {
	for _, k := range strings.Fields("prompt_tokens completion_tokens cache_tokens cache_creation_tokens cache_creation_tokens_5m cache_creation_tokens_1h") {
		if s.Fields[k].State == "invalid" {
			s.FormatErrors = append(s.FormatErrors, k+"_invalid")
		}
	}
	p := s.Fields["prompt_tokens"].Int64()
	if p == nil {
		return
	}
	w5, w1 := s.Fields["cache_creation_tokens_5m"].Int64(), s.Fields["cache_creation_tokens_1h"].Int64()
	if s.Write != nil {
		if (w5 != nil && *w5 > *s.Write) || (w1 != nil && *w1 > *s.Write) || (w5 != nil && w1 != nil && *w5 > *s.Write-*w1) {
			s.FormatErrors = append(s.FormatErrors, "cache_write_split_exceeds_total")
		}
	} else if s.Fields["cache_creation_tokens"].State == "missing" && w5 != nil && w1 != nil {
		// Both TTL subtotals alone cannot prove there is no unclassified write.
		s.Gaps = append(s.Gaps, "cache_write_total_missing")
	}
	if len(s.FormatErrors) > 0 {
		return
	}
	switch s.Semantic {
	case "anthropic":
		s.Fresh = p
		if s.Read != nil && s.Write != nil {
			t, ok := addCounts(*p, *s.Read)
			if ok {
				t, ok = addCounts(t, *s.Write)
			}
			if !ok {
				s.FormatErrors = append(s.FormatErrors, "total_overflow")
				return
			}
			s.Total = ptr(t)
		}
	case "openai":
		// OpenAI's input already includes cached tokens. An overlapping/unknown
		// write category does not invalidate the known total.
		s.Total = p
		if s.Read != nil && *s.Read <= *p && (s.Write == nil || *s.Write == 0) {
			s.Fresh = ptr(*p - *s.Read)
		}
		if s.Read != nil && *s.Read > *p {
			s.FormatErrors = append(s.FormatErrors, "cache_read_exceeds_total")
			s.Fresh = nil
		}
	}
}
