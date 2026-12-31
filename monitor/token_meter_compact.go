package monitor

import (
	"bytes"
	"compress/zlib"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
	"sync"

	"github.com/yl0711-coder/newapi-monitor/internal/metering"
)

// Immutable v1 dictionary. Only common schema keys and field fragments,
// never source values. zlib checks both the dictionary and decoded bytes.
// total stays SQL-visible for the indexed peer branch. All other operands
// are decoded only for a bounded page, a local detail or a decision.
const tokenProjectionDictionary = `{"layout_version":"newapi-text-v1","semantic":"anthropic","path":"/v1/messages","protocol":"messages","mapped_model":"","config_version":"","billing_source":"wallet","mode":"ratio","total":,"fresh":,"read":0,"write":0,"output":,"quota_per_unit":500000,"fields":{"billing_mode":{"state":"valid","kind":"string","value":"ratio"},"billing_source":{"state":"valid","kind":"string","value":"wallet"},"cache_creation_tokens":{"state":"valid","kind":"number","raw":"0","value":"0"},"cache_tokens":{"state":"valid","kind":"number","raw":"0","value":"0"},"completion_ratio":{"state":"valid","kind":"number","raw":"2","value":"2"},"completion_tokens":{"state":"valid","kind":"number","raw":"","value":""},"config_version":{"state":"valid","kind":"string","value":""},"group_ratio":{"state":"valid","kind":"number","raw":"1","value":"1"},"is_model_mapped":{"state":"valid","kind":"bool","value":"true"},"model_price":{"state":"sentinel","kind":"number","raw":"-1","reason":"minus_one"},"model_ratio":{"state":"valid","kind":"number","raw":"1","value":"1"},"prompt_tokens":{"state":"valid","kind":"number","raw":"","value":""},"quota_per_unit":{"state":"valid","kind":"number","raw":"500000","value":"500000"},"request_path":{"state":"valid","kind":"string","value":"/v1/messages"},"upstream_model_name":{"state":"valid","kind":"string","value":""},"usage_semantic":{"state":"valid","kind":"string","value":"anthropic"}},"gaps":[],"format_errors":[]}`
const tokenProjectionMax = 256 << 10

type tokenPacked struct {
	V       int    `json:"tm_v"`
	Total   *int64 `json:"total"`
	Payload string `json:"data"`
}

var tokenProjectionWriters = sync.Pool{New: func() any {
	w, err := zlib.NewWriterLevelDict(io.Discard, 3, []byte(tokenProjectionDictionary))
	if err != nil {
		panic(err)
	}
	return w
}}
var errTokenProjection = errors.New("invalid token observation projection")

func packTokenUsage(raw string) string {
	if len(raw) < 384 || len(raw) > tokenProjectionMax {
		return raw
	}
	var head struct {
		Total *int64 `json:"total"`
	}
	if json.Unmarshal([]byte(raw), &head) != nil {
		return raw
	}
	w := tokenProjectionWriters.Get().(*zlib.Writer)
	var buf bytes.Buffer
	w.Reset(&buf)
	_, err := w.Write([]byte(raw))
	closeErr := w.Close()
	w.Reset(io.Discard)
	tokenProjectionWriters.Put(w)
	if err != nil || closeErr != nil {
		return raw
	}
	v := tokenMeterProjectionJSON(tokenPacked{1, head.Total, base64.RawStdEncoding.EncodeToString(buf.Bytes())})
	if len(v) >= len(raw) {
		return raw
	}
	return v
}

func tokenUsage(raw string) (string, error) {
	if !strings.Contains(raw, `"tm_v":`) && !strings.Contains(raw, `"data":`) {
		return raw, nil
	}
	var v tokenPacked
	if len(raw) > tokenProjectionMax || json.Unmarshal([]byte(raw), &v) != nil || v.V != 1 || tokenMeterProjectionJSON(v) != raw {
		return "", errTokenProjection
	}
	data, err := base64.RawStdEncoding.Strict().DecodeString(v.Payload)
	if err != nil {
		return "", errTokenProjection
	}
	src := bytes.NewReader(data)
	reader, err := zlib.NewReaderDict(src, []byte(tokenProjectionDictionary))
	if err != nil {
		return "", errTokenProjection
	}
	decoded, err := io.ReadAll(io.LimitReader(reader, tokenProjectionMax+1))
	end := reader.Close()
	if err != nil || end != nil || len(decoded) > tokenProjectionMax || src.Len() != 0 {
		return "", errTokenProjection
	}
	var check struct {
		Total *int64 `json:"total"`
	}
	if json.Unmarshal(decoded, &check) != nil || (check.Total == nil) != (v.Total == nil) || check.Total != nil && *check.Total != *v.Total {
		return "", errTokenProjection
	}
	return string(decoded), nil
}

// Legacy projections have no encoding marker. Decoding is local: no code
// in this path may fetch source data to replace a missing or damaged row.
func tokenUsageSnapshot(raw string) (metering.Snapshot, error) {
	var s metering.Snapshot
	data, err := tokenUsage(raw)
	if err != nil {
		return s, err
	}
	err = json.Unmarshal([]byte(data), &s)
	return s, err
}

func (r *tokenMeterResultRow) readPageUsage() error {
	if r.PageUsage == "" {
		return nil
	}
	raw, err := tokenUsage(r.PageUsage)
	if err != nil {
		return err
	}
	var v struct {
		Total, Read, Write, Output *int64
		Layout                     string `json:"layout_version"`
		Path                       string
		Fields                     struct {
			Prompt struct{ Value json.RawMessage } `json:"prompt_tokens"`
		}
	}
	if err = json.Unmarshal([]byte(raw), &v); err != nil {
		return err
	}
	r.Total, r.CacheRead, r.CacheWrite, r.Output = v.Total, v.Read, v.Write, v.Output
	if n, e := strconv.ParseInt(strings.Trim(string(v.Fields.Prompt.Value), `"`), 10, 64); e == nil {
		r.Input = &n
	}
	r.Parser, r.Route = v.Layout, v.Path
	return nil
}
