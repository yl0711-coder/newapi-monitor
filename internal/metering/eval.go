package metering

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
)

// EvalUsage is limited to the counters with established meanings on /v1/messages.
// In particular, TTL subtotals and supplier-specific counters do not increase Total.
type EvalUsage struct {
	UncachedInput *int64 `json:"uncached_input"`
	CacheRead     *int64 `json:"cache_read"`
	CacheWrite    *int64 `json:"cache_write"`
	CacheWrite5m  *int64 `json:"cache_write_5m"`
	CacheWrite1h  *int64 `json:"cache_write_1h"`
	TotalInput    *int64 `json:"total_input"`
	Output        *int64 `json:"output"`
}

func evalUsage(u *StreamUsage) *EvalUsage {
	if u == nil {
		return nil
	}
	return &EvalUsage{UncachedInput: u.Fields["input_tokens"].Int64(),
		CacheRead: u.Fields["cache_read_input_tokens"].Int64(), CacheWrite: u.Fields["cache_creation_input_tokens"].Int64(),
		CacheWrite5m: u.Fields["ephemeral_5m_input_tokens"].Int64(), CacheWrite1h: u.Fields["ephemeral_1h_input_tokens"].Int64(),
		TotalInput: u.Total, Output: u.Fields["output_tokens"].Int64()}
}

// FixedEval is a measurement of one self-authored test. The request fingerprint
// identifies the input; the response fingerprint distinguishes repeated runs.
type FixedEval struct {
	Model          string     `json:"model"`
	Protocol       string     `json:"protocol"`
	Stream         bool       `json:"stream"`
	MaxTokens      int64      `json:"max_tokens"`
	RequestBytes   int        `json:"request_bytes"`
	TextBytes      int        `json:"text_bytes"`
	MessageCount   int        `json:"message_count"`
	HasSystem      bool       `json:"has_system"`
	HasTools       bool       `json:"has_tools"`
	RequestSHA256  string     `json:"request_sha256"`
	ResponseSHA256 string     `json:"response_sha256"`
	Start          *EvalUsage `json:"start"`
	Final          *EvalUsage `json:"final"`
	Starts         int        `json:"message_start"`
	Deltas         int        `json:"message_delta"`
	Stops          int        `json:"message_stop"`
}

// ReplayFixedEval reads the self-authored archive's single user text format.
// Refuse inputs outside this format so omitted input conditions cannot appear
// equivalent. Only the digest, text length and numeric usage escape this call.
func ReplayFixedEval(req, response []byte) (FixedEval, error) {
	var out FixedEval
	obj, err := Object(req, 256<<10, 12)
	if err != nil || len(obj) != 4 {
		return out, errors.New("unsupported fixed Eval request")
	}
	var messages []struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	}
	stream := (*bool)(nil)
	if json.Unmarshal(obj["model"], &out.Model) != nil || !safeLabel(out.Model) ||
		json.Unmarshal(obj["stream"], &stream) != nil || stream == nil ||
		json.Unmarshal(obj["max_tokens"], &out.MaxTokens) != nil || out.MaxTokens <= 0 ||
		json.Unmarshal(obj["messages"], &messages) != nil || len(messages) != 1 || messages[0].Role != "user" || messages[0].Content == "" {
		return FixedEval{}, errors.New("invalid fixed Eval input conditions")
	}
	out.Protocol, out.Stream = "messages", *stream
	out.MessageCount, out.RequestBytes, out.TextBytes = len(messages), len(req), len(messages[0].Content)
	if out.Stream {
		s := ReadAnthropicSSE(bytes.NewReader(response))
		if s.Error != "" || s.Final == nil || s.Start == nil {
			return FixedEval{}, errors.New("incomplete fixed Eval stream")
		}
		out.Start, out.Final = evalUsage(s.Start), evalUsage(s.Final)
		out.Starts, out.Deltas, out.Stops = s.Starts, s.Deltas, s.Stops
	} else {
		record, e := Object(response, 1<<20, 32)
		fields := make(map[string]Field)
		var kind string
		if e != nil || json.Unmarshal(record["type"], &kind) != nil || kind != "message" || !overlayUsage(fields, record["usage"]) {
			return FixedEval{}, errors.New("invalid fixed Eval response")
		}
		out.Final = evalUsage(copyUsage(fields))
	}
	if out.Final.TotalInput == nil || out.Final.Output == nil {
		return FixedEval{}, errors.New("incomplete fixed Eval metering")
	}
	requestHash, responseHash := sha256.Sum256(req), sha256.Sum256(response)
	out.RequestSHA256, out.ResponseSHA256 = hex.EncodeToString(requestHash[:]), hex.EncodeToString(responseHash[:])
	return out, nil
}
