package monitor

import (
	"encoding/json"
	"gorm.io/gorm"
	"regexp"
	"slices"
	"strings"
	"time"
)

// This deployment-owned allowlist is never populated from a page or included
// in an API response. A price is a contract ceiling in minor currency units
// for one exact request, not a local estimate based on video duration.
type sdContract struct {
	// Deployment-owned, single-use permit. An empty alias keeps the
	// ordinary delivery contract. No UI parameter can select a route.
	VerifyOnce                                                                              string `json:",omitempty"`
	Role                                                                                    string
	Routes                                                                                  map[string]string
	Environment, Customer, Delivery, Account, Project, Model, KeyVersion, Identifier, Owner string
	Version, Expires                                                                        int64
	Tasks                                                                                   map[string]sdTaskPermit
	Assets                                                                                  map[string][]sdAsset
	ArtifactHost                                                                            string
	MaxBytes                                                                                int64
	Prices                                                                                  []sdRate
}
type sdTaskPermit struct {
	ID, CaseID string
	Expires    int64
}
type sdAsset struct{ ID, Role string }
type sdRate struct {
	Kind, Resolution, Asset, Payer, Currency, Proof, Actor string
	Duration                                               int
	Audio                                                  bool
	Upper, Single, Daily, Expires                          int64
}
type sdQuote struct {
	Network                                []sdNetCheck
	Payer, Currency, Proof, Label, Binding string
	Upper, Budget, Expires                 int64
}

func (m *Monitor) sdLive() bool {
	s := m.cfg.Seedance
	return s.Enabled && s.Ark && !s.Simulation && s.Environment != "" && s.Environment != "simulation" && s.Contract != "" && m.sdSecure() && !m.cfg.LocalSnapshotOnly && !m.cfg.LocalAuthBypass && !m.cfg.LogChainOnDemandOnly
}
func (m *Monitor) sdContractFor(d sdDelivery) (sdContract, bool) {
	s := m.cfg.Seedance
	if !m.sdLive() || !d.HasKey || d.Paused || !d.Verified || d.End != 0 || d.Provider != "ark" || d.Protocol != "ark-v3" || d.Origin != "https://ark.cn-beijing.volces.com" || d.Identifier != "server" || m.sdIdentifier(d) == "" {
		return sdContract{}, false
	}
	var policies []sdContract
	if json.Unmarshal([]byte(s.Contract), &policies) != nil {
		return sdContract{}, false
	}
	var found sdContract
	for _, p := range policies {
		if p.Environment != s.Environment || p.Delivery != d.ID || p.Version != d.Version {
			continue
		}
		if found.Delivery != "" || p.Expires <= time.Now().Unix() || p.Customer != d.Customer || p.Account != d.Account || p.Project != d.Project || p.Model != d.Model || p.Identifier != d.Identifier || p.KeyVersion != s.KeyVersion || !sdSafeLabel(p.Owner) {
			return sdContract{}, false
		}
		found = p
	}
	return found, found.Delivery != ""
}

func (m *Monitor) sdQuoteFor(tx *gorm.DB, d sdDelivery, s sdSpec, actor string, now int64) (sdQuote, error) {
	if d.Protocol == "mock-v1" && s.Scenario != "live" {
		return sdQuote{Payer: s.Payer, Currency: "POINT", Proof: "mock-v1", Label: "模拟 POINT · v1", Upper: sdPrice(s), Budget: m.cfg.Seedance.Budget}, nil
	}
	p, ok := m.sdContractFor(d)
	if !ok || p.VerifyOnce != "" || s.Scenario != "live" || !m.cfg.Seedance.Create || !m.cfg.Seedance.Query || d.Concurrency <= 0 {
		return sdQuote{}, errWBForbidden
	}
	if _, err := sdContent(p, s); err != nil {
		return sdQuote{}, err
	}
	var q sdQuote
	for _, v := range p.Prices {
		if v.Payer != s.Payer || v.Actor != actor || v.Kind != s.Kind || v.Resolution != s.Resolution || v.Asset != s.Asset || v.Audio != s.Audio || v.Duration != s.Duration {
			continue
		}
		if q.Proof != "" || v.Expires <= now || v.Upper <= 0 || v.Single < v.Upper || v.Daily < v.Upper || !sdSafeLabel(v.Proof) || !slices.Contains([]string{"CNY", "USD"}, v.Currency) {
			return sdQuote{}, errWBForbidden
		}
		q = sdQuote{Payer: v.Payer, Currency: v.Currency, Proof: v.Proof, Label: v.Currency + " 最小货币单位 · " + v.Proof, Upper: v.Upper, Budget: v.Daily, Expires: min(p.Expires, v.Expires), Binding: wbDigest(m.cfg.Seedance.Secret, "contract-v1", wbJSON(p), m.sdIdentifier(d))}
	}
	if q.Proof == "" {
		return q, errWBForbidden
	}
	checks, err := m.sdNetworkSet(tx, d, "create", "lookup")
	if err != nil {
		return sdQuote{}, err
	}
	q.Network = checks
	for _, c := range checks {
		q.Binding = wbDigest(m.cfg.Seedance.Secret, q.Binding, c.binding, wbJSON(c.Policy))
		q.Expires = min(q.Expires, c.Expires)
	}
	return q, nil
}
func (m *Monitor) sdExecution(tx *gorm.DB, d sdDelivery, r sdRun, task string, probe bool) (seedanceProvider, error) {
	if !m.sdCanRun(d) || !m.cfg.Seedance.Query {
		return nil, errWBForbidden
	}
	if m.sdSimulation() {
		return m.sdAdapter(), nil
	}
	p, ok := m.sdContractFor(d)
	if !ok || probe && (!m.cfg.Seedance.Probe || p.ArtifactHost == "" || p.MaxBytes <= 0) {
		return nil, errWBForbidden
	}
	if !sdAllowedTask(p, r, task) || r.Mode == sdOnceMode && probe {
		return nil, errWBForbidden
	}
	actions := []string{"lookup"}
	if task == "" {
		actions = append(actions, "create")
	}
	if probe {
		actions = append(actions, "probe")
	}
	checks, err := m.sdNetworkSet(tx, d, actions...)
	if err != nil {
		return nil, err
	}
	if err = sdOriginalNetwork(tx, r.ID, checks); err != nil {
		return nil, err
	}
	a := sdArk{client: sdArkClient(), policy: p, identifier: m.sdIdentifier(d)}
	if probe {
		a.output = sdHostClient(p.ArtifactHost)
	}
	if fake, ok := m.sdProvider.(sdArk); ok {
		a.client = fake.client
		a.output = fake.output
	}
	action := "lookup"
	if task == "" {
		action = "create"
	}
	a.client = m.sdGuardClient(a.client, r, d, task, action, p, checks)
	if probe {
		a.output = m.sdGuardClient(a.output, r, d, task, "probe", p, checks)
	}
	return a, nil
}
func sdTaskApproved(p sdContract, caseID, task string) bool {
	for _, permit := range p.Tasks {
		if task != "." && permit.ID == task && permit.CaseID == caseID && permit.Expires > time.Now().Unix() && sdTraceFormat.MatchString(task) && !strings.Contains(task, "..") {
			return true
		}
	}
	return false
}

var sdAssetID = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9_-]{1,95}$")

func sdContent(p sdContract, s sdSpec) ([]map[string]any, error) {
	out := []map[string]any{{"type": "text", "text": "A small cloud over a blue lake."}}
	if s.Kind == "text" && s.Asset == "" {
		return out, nil
	}
	assets := p.Assets[s.Asset]
	if !s.Authorized || !sdSafeLabel(s.Asset) || len(assets) == 0 || len(assets) > 12 {
		return nil, errWBInvalid
	}
	n := map[string]int{}
	ids := map[string]bool{}
	for _, a := range assets {
		kind := map[string]string{"first_frame": "image_url", "last_frame": "image_url", "reference_image": "image_url", "reference_video": "video_url", "reference_audio": "audio_url"}[a.Role]
		if kind == "" || ids[a.ID] || !sdAssetID.MatchString(a.ID) {
			return nil, errWBInvalid
		}
		n[a.Role]++
		ids[a.ID] = true
		out = append(out, map[string]any{"type": kind, kind: map[string]string{"url": "asset://" + a.ID}, "role": a.Role})
	}
	switch s.Kind {
	case "image":
		if len(assets) == 1 && n["first_frame"] == 1 {
			return out, nil
		}
	case "frames":
		if len(assets) == 2 && assets[0].Role == "first_frame" && n["last_frame"] == 1 {
			return out, nil
		}
	case "multimodal":
		if n["first_frame"]+n["last_frame"] == 0 && n["reference_image"] <= 9 && n["reference_video"] <= 3 && n["reference_audio"] <= 3 && n["reference_image"]+n["reference_video"] > 0 {
			return out, nil
		}
	case "edit", "extend":
		if n["reference_video"] == 1 && len(assets) == 1 && !s.Audio {
			if s.Kind == "extend" {
				out[0]["text"] = "Continue the reference video."
			} else {
				out[0]["text"] = "Edit the reference video to show a blue sky."
			}
			return out, nil
		}
	}
	return nil, errWBInvalid
}
