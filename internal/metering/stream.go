package metering

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"strings"
)

type StreamUsage struct {
	Fields map[string]Field `json:"fields"`
	Total  *int64           `json:"total"`
}
type StreamEvidence struct {
	Start  *StreamUsage `json:"start,omitempty"`
	Final  *StreamUsage `json:"final,omitempty"`
	Starts int          `json:"message_start"`
	Deltas int          `json:"message_delta"`
	Stops  int          `json:"message_stop"`
	Error  string       `json:"error,omitempty"`
}

func overlayUsage(fields map[string]Field, raw json.RawMessage) bool {
	o, e := Object(raw, 64<<10, 12)
	if e != nil {
		return false
	}
	for _, k := range strings.Fields("input_tokens output_tokens cache_read_input_tokens cache_creation_input_tokens credit_usage kiro_credits kiro_actual_input_tokens kiro_billable_input_tokens kiro_excluded_input_tokens") {
		if v, ok := o[k]; ok {
			integer := k != "credit_usage" && k != "kiro_credits"
			f := Number(v, integer, k != "kiro_excluded_input_tokens")
			fields[k] = f
			if f.State != "valid" {
				return false
			}
		}
	}
	if v, ok := o["credit_unit"]; ok {
		fields["credit_unit"] = Text(v, enum("credit", "credits"))
	}
	if rawTTL, ok := o["cache_creation"]; ok {
		ttl, e := Object(rawTTL, 8192, 4)
		if e != nil {
			return false
		}
		for _, k := range []string{"ephemeral_5m_input_tokens", "ephemeral_1h_input_tokens"} {
			if raw, ok := ttl[k]; ok {
				f := Number(raw, true, true)
				fields[k] = f
				if f.State != "valid" {
					return false
				}
			}
		}
	}
	return true
}
func copyUsage(f map[string]Field) *StreamUsage {
	s := &StreamUsage{Fields: make(map[string]Field, len(f))}
	for k, v := range f {
		s.Fields[k] = v
	}
	a, b, c := f["input_tokens"].Int64(), f["cache_read_input_tokens"].Int64(), f["cache_creation_input_tokens"].Int64()
	if a != nil && b != nil && c != nil {
		ttl5, ttl1 := f["ephemeral_5m_input_tokens"].Int64(), f["ephemeral_1h_input_tokens"].Int64()
		if ttl5 != nil && *ttl5 > *c || ttl1 != nil && *ttl1 > *c || ttl5 != nil && ttl1 != nil && *ttl5 > *c-*ttl1 {
			return s
		}
		if n, ok := addCounts(*a, *b); ok {
			if n, ok = addCounts(n, *c); ok {
				s.Total = ptr(n)
			}
		}
	}
	return s
}

// ReadAnthropicSSE processes an already archived test response. Only complete
// streams expose Final. Neither message content nor raw parse errors escape.
func ReadAnthropicSSE(r io.Reader) StreamEvidence {
	const maxBytes = 16 << 20
	limit := &io.LimitedReader{R: r, N: maxBytes + 1}
	scan := bufio.NewScanner(limit)
	scan.Buffer(make([]byte, 16<<10), 256<<10)
	var out StreamEvidence
	fields := map[string]Field{}
	var data bytes.Buffer
	var eventName string
	handle := func() {
		if data.Len() == 0 {
			return
		}
		o, err := Object(bytes.TrimSuffix(data.Bytes(), []byte{'\n'}), 256<<10, 20)
		if err != nil {
			out.Error = "invalid_event_json"
			return
		}
		var kind string
		if json.Unmarshal(o["type"], &kind) != nil || (eventName != "" && eventName != kind) {
			out.Error = "invalid_event_type"
			return
		}
		switch kind {
		case "message_start":
			out.Starts++
			if out.Starts != 1 || out.Stops != 0 {
				out.Error = "invalid_event_order"
				return
			}
			var start struct {
				Usage json.RawMessage `json:"usage"`
			}
			if json.Unmarshal(o["message"], &start) != nil || !overlayUsage(fields, start.Usage) {
				out.Error = "invalid_start_usage"
				return
			}
			out.Start = copyUsage(fields)
		case "message_delta":
			out.Deltas++
			if out.Starts != 1 || out.Stops != 0 {
				out.Error = "invalid_event_order"
				return
			}
			if raw, ok := o["usage"]; ok && !overlayUsage(fields, raw) {
				out.Error = "invalid_delta_usage"
			}
		case "message_stop":
			out.Stops++
			if out.Starts != 1 || out.Stops != 1 {
				out.Error = "invalid_event_order"
			}
		case "error":
			out.Error = "stream_error"
		case "ping":
		default:
			if out.Starts != 1 || out.Stops != 0 {
				out.Error = "invalid_event_order"
			}
		}
	}
	for scan.Scan() {
		line := scan.Text()
		if line == "" {
			handle()
			data.Reset()
			eventName = ""
			if out.Error != "" {
				return out
			}
			continue
		}
		if t, ok := strings.CutPrefix(line, "event:"); ok {
			eventName = strings.TrimSpace(t)
		}
		if t, ok := strings.CutPrefix(line, "data:"); ok {
			data.WriteString(strings.TrimPrefix(t, " "))
			data.WriteByte('\n')
			if data.Len() > 256<<10 {
				out.Error = "event_too_large"
				return out
			}
		}
	}
	switch {
	case limit.N <= 0:
		out.Error = "stream_too_large"
	case scan.Err() != nil:
		out.Error = "stream_read_error"
	case data.Len() > 0 || eventName != "":
		out.Error = "partial_event"
	case out.Starts != 1 || out.Stops != 1:
		out.Error = "stream_not_closed"
	default:
		out.Final = copyUsage(fields)
	}
	return out
}
