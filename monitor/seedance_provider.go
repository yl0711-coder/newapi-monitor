package monitor

import (
	"context"
	"slices"
	"strings"
	"time"
)

type sdSpec struct {
	Mode, Kind, Resolution, Asset, Parent, Scenario, Payer string
	Duration                                               int
	Audio, Authorized, Partial                             bool
}
type sdResult struct {
	observed, elapsed                         int64
	headAttempted                             bool
	unclassifiedError                         bool      // Error message with no machine-readable code. Never store the message.
	lookupResult                              *sdResult // Separate metadata for the GET preceding a probe.
	Status, Task, Code, RequestID, Identifier string
	HTTP                                      int
	Artifact                                  bool
}
type seedanceProvider interface {
	CreateOnce(context.Context, sdDelivery, sdSpec, string) sdResult
	GetTask(context.Context, sdDelivery, string, string) sdResult
	ProbeArtifact(context.Context, sdDelivery, string) sdResult
}

func (m *Monitor) sdSimulation() bool {
	s := m.cfg.Seedance
	return s.Enabled && s.Simulation && s.Environment == "simulation" && !m.cfg.LocalSnapshotOnly && !m.cfg.LogChainOnDemandOnly && !m.cfg.LocalAuthBypass
}
func (m *Monitor) sdCanRun(d sdDelivery) bool {
	if m.sdLive() {
		_, ok := m.sdContractFor(d)
		return ok
	}
	return m.sdSimulation() && m.sdSecure() && d.Protocol == "mock-v1" && d.Provider == "simulation" && !d.Paused && d.Identifier != "unknown" && (d.Identifier != "server" || m.sdIdentifier(d) != "")
}
func (m *Monitor) sdAdapter() seedanceProvider {
	if m.sdProvider != nil {
		return m.sdProvider
	}
	return sdSimulator{}
}
func sdValidateSpec(s sdSpec) error {
	if !slices.Contains([]string{"standard", "reproduce", "retest"}, s.Mode) || !slices.Contains([]string{"480p", "720p"}, s.Resolution) || s.Duration < 4 || s.Duration > 10 || !sdSafeLabel(s.Payer) {
		return errWBInvalid
	}
	roles := map[string]string{"text": "", "image": "sample-image", "frames": "sample-pair", "multimodal": "sample-mix", "edit": "sample-video", "extend": "sample-video"}
	asset, ok := roles[s.Kind]
	if s.Scenario == "live" && ok && s.Kind != "text" && sdSafeLabel(s.Asset) {
		asset = s.Asset
	}
	if !ok || s.Asset != asset || s.Asset != "" && !s.Authorized || s.Audio && (s.Kind == "edit" || s.Kind == "extend") {
		return errWBInvalid
	}
	if !slices.Contains([]string{"live", "success", "reject", "failure", "expired", "cancelled", "timeout", "unknown", "missing", "limited", "link_expired", "create_limited", "ip_denied", "account_overdue", "model_denied", "concurrent"}, s.Scenario) {
		return errWBInvalid
	}
	return nil
}

// The simulator creates local references only.
type sdSimulator struct{}

func (sdSimulator) CreateOnce(_ context.Context, _ sdDelivery, s sdSpec, identifier string) sdResult {
	switch s.Scenario {
	case "ip_denied", "account_overdue", "model_denied":
		return sdResult{Status: "rejected", HTTP: 403, Code: map[string]string{"ip_denied": "IPRestriction", "account_overdue": "AccountOverdueError", "model_denied": "ModelNotOpen"}[s.Scenario]}
	case "create_limited":
		return sdResult{Status: "rejected", HTTP: 429, Code: "RateLimitExceeded"}
	case "concurrent":
		return sdResult{Status: "rejected", HTTP: 429, Code: "ConcurrencyLimitExceeded"}
	case "unknown":
		return sdResult{Status: "unknown"}
	case "reject":
		return sdResult{Status: "rejected", HTTP: 403, Code: "AuthenticationError"}
	}
	label := "configured"
	if identifier != "" {
		label = "sent"
	}
	return sdResult{Status: "accepted", Task: s.Scenario + "." + wbID(), HTTP: 200, Identifier: label}
}
func (sdSimulator) GetTask(_ context.Context, _ sdDelivery, id, identifier string) sdResult {
	scenario, _, _ := strings.Cut(id, ".")
	status := map[string]string{"failure": "failed", "expired": "expired", "cancelled": "cancelled", "timeout": "running", "limited": "limited"}[scenario]
	if status == "" {
		status = "succeeded"
	}
	label := "missing"
	if identifier != "" {
		label = "matched"
	}
	r := sdResult{Task: id, Status: status, HTTP: 200, Artifact: status == "succeeded" && scenario != "missing", Identifier: label}
	if status == "limited" {
		r.HTTP = 429
		r.Code = "RateLimitExceeded"
	}
	if status == "failed" {
		r.Code = "TaskFailed"
	}
	return r
}
func (sdSimulator) ProbeArtifact(_ context.Context, _ sdDelivery, id string) sdResult {
	if strings.HasPrefix(id, "link_expired.") {
		return sdResult{Status: "unavailable", HTTP: 410, Code: "ExpiredLink"}
	}
	if strings.HasPrefix(id, "missing.") {
		return sdResult{Status: "unavailable", HTTP: 404}
	}
	return sdResult{Status: "available", HTTP: 200}
}
func sdPollable(s string) bool {
	return slices.Contains([]string{"pending_lookup", "accepted", "queued", "running", "limited", "query_unknown", "polling"}, s)
}
func sdFresh(t int64) bool { return t > 0 && time.Now().Unix()-t < 86400 }
