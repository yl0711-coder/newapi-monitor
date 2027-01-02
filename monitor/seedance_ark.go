package monitor

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

const sdArkPath = "https://ark.cn-beijing.volces.com/api/v3/contents/generations/tasks"

// Only a fixed contract is decoded. Provider messages, output URLs and prompts
// are never returned to persistence. Missing or rewritten replies fail closed.
func sdArkResponse(resp *http.Response, created bool, task, identifier string) sdResult {
	return sdDecodeArk(resp, created, task, identifier, nil)
}
func sdDecodeArk(resp *http.Response, created bool, task, identifier string, video *string) sdResult {
	unknown := sdResult{HTTP: resp.StatusCode, Status: "query_unknown"}
	if created {
		unknown.Status = "unknown"
	}
	if trace := resp.Header.Get("X-Request-Id"); sdTraceFormat.MatchString(trace) {
		unknown.RequestID = trace
	}
	if !created && resp.StatusCode == 429 {
		unknown.Status = "limited"
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, 65537))
	if err != nil || len(b) > 65536 {
		return unknown
	}
	var o struct {
		ID, Status string
		RequestID  string `json:"request_id"`
		Identifier string `json:"safety_identifier"`
		Content    struct {
			Video string `json:"video_url"`
		}
		Error struct{ Code, Message string }
	}
	if json.Unmarshal(b, &o) != nil {
		return unknown
	}
	// Only keep the comparison, never the echoed value. On creation a
	// contradictory binding leaves the outcome unknown (no automatic retry).
	if o.Identifier != "" && (created || o.ID == task) && subtle.ConstantTimeCompare([]byte(o.Identifier), []byte(identifier)) != 1 {
		unknown.Identifier = "mismatch"
		if created {
			return unknown
		}
	}
	r := unknown
	if r.RequestID == "" && sdTraceFormat.MatchString(o.RequestID) {
		r.RequestID = o.RequestID
	}
	r.Code = sdPublicCode(o.Error.Code)
	r.unclassifiedError = o.Error.Code == "" && strings.TrimSpace(o.Error.Message) != ""
	// "not sent" can be established only by the local admission gate.
	if r.Code == "NetworkAuthorizationPending" {
		r.Code = "其他错误"
	}
	if resp.StatusCode != 429 && resp.StatusCode >= 400 {
		message := strings.ToLower(o.Error.Message)
		if o.Error.Code == "AuthenticationError" && strings.Contains(message, "api key status is not active") {
			r.Code = "KeyInactive"
		}
		if resp.StatusCode == 403 && (strings.Contains(message, "source ip is not in the whitelist") || strings.Contains(message, "source ip is not allowed")) {
			r.Code = "IPRestriction"
		}
	}
	if resp.StatusCode/100 != 2 {
		if !created && o.ID != "" && o.ID != task {
			return sdResult{Status: "query_unknown", HTTP: resp.StatusCode, RequestID: r.RequestID}
		}
		if !created && resp.StatusCode >= 400 && resp.StatusCode < 500 && o.Error.Code != "" {
			r.Status = "query_error"
		}
		if created && resp.StatusCode >= 400 && resp.StatusCode < 500 && resp.StatusCode != 408 && o.Error.Code != "" {
			r.Status = "rejected"
		}
		if !created && resp.StatusCode == 429 {
			r.Status = "limited"
		}
		return r
	}
	if !created && o.ID != "" && o.ID != task {
		return unknown
	}
	if o.Error.Code != "" && (created || o.ID == "" || !sdTaskFailure(o.Status, o.Error.Code)) {
		if !created {
			r.Status = "query_error"
		}
		return r
	}
	if !sdTraceFormat.MatchString(o.ID) || strings.Contains(o.ID, "..") {
		return unknown
	}
	if created {
		if o.Status == "failed" || o.Status == "cancelled" || o.Status == "expired" {
			return unknown
		}
		r.Task = o.ID
		r.Status = "accepted"
		if identifier != "" {
			r.Identifier = "sent"
		}
		return r
	}
	if task != o.ID || !slices.Contains([]string{"queued", "running", "succeeded", "failed", "expired", "cancelled"}, o.Status) {
		return unknown
	}
	r.Status = o.Status
	r.Artifact = o.Content.Video != "" && o.Status == "succeeded"
	r.Task = o.ID
	if o.Identifier == "" {
		r.Identifier = "missing"
	} else if r.Identifier != "mismatch" {
		r.Identifier = "matched"
	}
	if r.Identifier == "mismatch" {
		r.Artifact = false
	} else if video != nil && r.Artifact && r.Identifier == "matched" {
		*video = o.Content.Video
	}
	return r
}

// N06 checks the GET itself. A contract-valid task failure is still an
// authenticated lookup. The caller has already compared the requested ID.
func sdOnceVerified(r sdResult) bool {
	if r.HTTP != http.StatusOK || r.Task == "" || r.Identifier == "mismatch" || r.unclassifiedError {
		return false
	}
	return sdTaskFailure(r.Status, r.Code) || r.Code == "" && slices.Contains([]string{"queued", "running", "succeeded"}, r.Status)
}

type sdArk struct {
	policy     sdContract
	identifier string
	output     *http.Client
	client     *http.Client
	key        string
}

func (a sdArk) request(ctx context.Context, task string, body []byte, identifier string, video *string) sdResult {
	create := task == ""
	target, method, state := sdArkPath, http.MethodPost, "unknown"
	if !create {
		if task == "." || !sdTraceFormat.MatchString(task) || strings.Contains(task, "..") {
			return sdResult{Status: "query_unknown"}
		}
		target += "/" + task
		method = http.MethodGet
		state = "query_unknown"
	}
	req, err := http.NewRequestWithContext(ctx, method, target, bytes.NewReader(body))
	if err != nil || a.client == nil {
		return sdResult{Status: state}
	}
	if _, guarded := a.client.Transport.(*sdWireGuard); a.key == "" && !guarded {
		return sdResult{Status: state}
	}
	req.Header.Set("Content-Type", "application/json")
	if a.key != "" {
		req.Header.Set("Authorization", "Bearer "+a.key)
	}
	req.GetBody = nil
	client := *a.client
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Do(req)
	if err != nil {
		return sdWireFailure(err, state)
	}
	defer func() { _ = resp.Body.Close() }()
	return sdDecodeArk(resp, create, task, identifier, video)
}
func (a sdArk) CreateOnce(ctx context.Context, d sdDelivery, s sdSpec, identifier string) sdResult {
	if d.Protocol != "ark-v3" || sdValidateSpec(s) != nil {
		return sdResult{Status: "blocked"}
	}
	content, err := sdContent(a.policy, s)
	if err != nil {
		return sdResult{Status: "blocked"}
	}
	body := map[string]any{"model": d.Model, "content": content, "duration": s.Duration, "resolution": s.Resolution, "generate_audio": s.Audio}
	if identifier != "" {
		body["safety_identifier"] = identifier
	}
	return a.request(ctx, "", []byte(wbJSON(body)), identifier, nil)
}
func (a sdArk) GetTask(ctx context.Context, d sdDelivery, task, id string) sdResult {
	if task == "" || d.Protocol != "ark-v3" {
		return sdResult{Status: "blocked"}
	}
	return a.request(ctx, task, nil, id, nil)
}
func (a sdArk) ProbeArtifact(ctx context.Context, d sdDelivery, task string) (out sdResult) {
	unknown := sdResult{Status: "unverified"}
	if a.output == nil || a.policy.MaxBytes <= 0 || d.Protocol != "ark-v3" || task == "" {
		return unknown
	}
	var raw string
	started := time.Now()
	result := a.request(ctx, task, nil, a.identifier, &raw)
	result.observed, result.elapsed = started.Unix(), time.Since(started).Milliseconds()
	defer func() { out.lookupResult = &result }()
	if result.Status == "network_blocked" {
		return result
	}
	if result.Identifier == "mismatch" {
		return sdResult{Status: "unverified", HTTP: result.HTTP, Identifier: "mismatch", RequestID: result.RequestID}
	}
	if result.Status != "succeeded" || result.Task != task || result.Identifier != "matched" || !result.Artifact {
		return unknown
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.Host != a.policy.ArtifactHost || u.User != nil || u.Port() != "" || u.Fragment != "" || u.Path == "" {
		return unknown
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, raw, nil)
	if err != nil {
		return unknown
	}
	head := time.Now()
	defer func() {
		out.headAttempted = true
		out.observed = head.Unix()
		out.elapsed = time.Since(head).Milliseconds()
	}()
	client := *a.output
	client.Jar = nil
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Do(req)
	if err != nil {
		return sdWireFailure(err, "unverified")
	}
	defer func() { _ = resp.Body.Close() }()
	unknown.HTTP = resp.StatusCode
	if resp.StatusCode == 429 {
		unknown.Code = "RateLimitExceeded"
	}
	switch resp.StatusCode {
	case 200:
		if resp.ContentLength > 0 && resp.ContentLength <= a.policy.MaxBytes && strings.HasPrefix(resp.Header.Get("Content-Type"), "video/") {
			unknown.Status = "available"
		}
	case 403, 404, 410:
		unknown.Status = "unavailable"
	}
	return unknown
}
