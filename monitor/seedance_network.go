package monitor

import (
	"encoding/json"
	"errors"
	"gorm.io/gorm"
	"net/netip"
	"strings"
	"time"
)

var errSDNetwork = errors.New("seedance network authorization not established")

// Bound by deployment. Never decode this type from an operator request.
type sdEgress struct {
	Environment, Role, Route, Revision, Checkpoint, Provider, Target, Action, Proof, Actor string
	Observed, Expires                                                                      int64
	Addresses                                                                              []string
}
type sdIPPolicy struct {
	Revision, Created, Expires, Confirmed               int64
	State                                               string
	Binding, Credential, Actor, Reviewer, Receipt, Boot string `json:"-"`
}
type sdAddress struct{ Owner, IP string }
type sdNetCheck struct {
	CustomerPolicy, CustomerExpires, CustomerConfirmed                            int64       `json:",omitempty"`
	CustomerState                                                                 string      `json:",omitempty"`
	CustomerEntries                                                               []sdAddress `json:",omitempty"`
	Confirmed                                                                     int64
	Entries                                                                       []sdAddress `json:",omitempty"`
	Environment, Action, Route, Target, Checkpoint, Revision, Mask, State, Reason string
	Proof, Allowed, Verified                                                      bool
	UpstreamIPVerified                                                            bool // Requires independent attribution by the upstream.
	Policy, Observed, Expires                                                     int64
	binding, credential, identity                                                 string
}

func (m *Monitor) sdBoot() string {
	// A database restore cannot restore the previous process attestation.
	m.sdBootOnce.Do(func() { m.sdBootID = wbID() })
	return m.sdBootID
}

func sdNormalizeAddresses(raw []sdAddress) ([]sdAddress, error) {
	if len(raw) == 0 || len(raw) > 64 {
		return nil, errWBInvalid
	}
	seen := map[sdAddress]bool{}
	var out []sdAddress
	for _, item := range raw {
		if item.Owner != "monitor" && item.Owner != "customer" && item.Owner != "gateway" {
			return nil, errWBInvalid
		}
		ip, err := netip.ParseAddr(strings.TrimSpace(item.IP))
		if err != nil || !ip.Is4() || !sdPublicTarget(ip) {
			return nil, errWBInvalid
		}
		item.IP = ip.String()
		if !seen[item] {
			seen[item] = true
			out = append(out, item)
		}
	}
	return out, nil
}
func sdMask(ip string) string {
	v := strings.Split(ip, ".")
	if len(v) != 4 {
		return ""
	}
	return v[0] + ".*.*." + v[3]
}
func (m *Monitor) sdIPDigest(d sdDelivery, owner, ip string) string {
	return wbDigest(m.cfg.Seedance.Secret, "sd-ip-v1", m.cfg.Seedance.Environment, d.Customer, d.ID, wbJSON(d.Version), owner, ip)
}

func (m *Monitor) sdRoute(d sdDelivery, action string) (sdEgress, error) {
	s := m.cfg.Seedance
	p, ok := m.sdContractFor(d)
	if !ok || p.Role != s.ExecutionRole || !sdSafeLabel(p.Role) || !sdSafeLabel(p.Routes[action]) {
		return sdEgress{}, errSDNetwork
	}
	target := "ark.cn-beijing.volces.com"
	switch action {
	case "create", "lookup":
	case "probe":
		target = p.ArtifactHost
	default:
		return sdEgress{}, errSDNetwork
	}
	if target == "" || strings.ContainsAny(target, "/ :@?#") {
		return sdEgress{}, errSDNetwork
	}
	var list []sdEgress
	decoder := json.NewDecoder(strings.NewReader(s.Egress))
	decoder.DisallowUnknownFields()
	if !json.Valid([]byte(s.Egress)) || decoder.Decode(&list) != nil {
		return sdEgress{}, errSDNetwork
	}
	var found sdEgress
	for _, v := range list {
		if v.Environment != s.Environment || v.Role != s.ExecutionRole || v.Provider != d.Provider || v.Action != action || v.Target != target {
			continue
		}
		// This build has one transport. Reject an unmapped next hop before
		// reading any secret, even if its label is in the deployment JSON.
		if v.Route != "direct" || found.Role != "" || p.Routes[action] != v.Revision || !sdSafeLabel(v.Checkpoint) || v.Proof != "fixed_binding" || !sdSafeLabel(v.Actor) || v.Observed <= 0 || v.Observed > time.Now().Unix() || v.Expires <= time.Now().Unix() {
			return sdEgress{}, errSDNetwork
		}
		var inputs []sdAddress
		for _, ip := range v.Addresses {
			inputs = append(inputs, sdAddress{"monitor", ip})
		}
		norm, err := sdNormalizeAddresses(inputs)
		if err != nil {
			return sdEgress{}, errSDNetwork
		}
		v.Addresses = nil
		for _, ip := range norm {
			v.Addresses = append(v.Addresses, ip.IP)
		}
		found = v
	}
	if found.Role == "" {
		return found, errSDNetwork
	}
	return found, nil
}

func (m *Monitor) sdPolicyQuery(tx *gorm.DB, d sdDelivery, a string) *gorm.DB {
	return tx.Table("sd_ip_policy").Where("env=? AND customer=? AND delivery=? AND version=? AND action=?", m.cfg.Seedance.Environment, d.Customer, d.ID, d.Version, a)
}
func (m *Monitor) sdCheckNetwork(tx *gorm.DB, d sdDelivery, action string) (sdNetCheck, error) {
	s := m.cfg.Seedance
	c := sdNetCheck{Action: action, Environment: s.Environment, State: "unknown", Reason: "Monitor 出口待核实，未发送"}
	var p sdIPPolicy
	if err := m.sdPolicyQuery(tx, d, action).Order("revision DESC").Limit(1).Find(&p).Error; err != nil {
		return c, err
	}
	c.Policy, c.Confirmed = p.Revision, p.Confirmed
	e, err := m.sdRoute(d, action)
	if err != nil {
		return c, err
	}
	var cipher string
	if err = tx.Raw("SELECT cipher FROM sd_credential_version WHERE delivery=? AND version=? AND purpose='model' AND key_version=? AND revoked=0", d.ID, d.Version, s.KeyVersion).Scan(&cipher).Error; err != nil || cipher == "" {
		return c, errSDNetwork
	}
	contract, valid := m.sdContractFor(d)
	if !valid {
		return c, errSDNetwork
	}
	c.credential = wbDigest(s.Secret, "credential", contract.Owner, s.KeyVersion, d.ID, wbJSON(d.Version), d.Customer, d.Account, d.Project, d.Model, d.Protocol, cipher, m.sdIdentifier(d))
	c.identity = wbDigest(s.Secret, "sd-network-identity", c.credential, e.Environment, e.Provider, e.Target, e.Role, e.Route, e.Checkpoint, action)
	c.binding = wbDigest(s.Secret, c.identity, wbJSON(e))
	c.Proof, c.Observed, c.Expires = true, e.Observed, e.Expires
	c.Route, c.Target, c.Checkpoint, c.Revision = e.Route, e.Target, e.Checkpoint, e.Revision
	masks := []string{}
	for _, ip := range e.Addresses {
		masks = append(masks, sdMask(ip))
	}
	c.Mask = strings.Join(masks, "、")
	c.Reason = "尚未登记该版本上游放行"
	if p.Revision == 0 {
		return c, errSDNetwork
	}
	c.State = p.State
	c.Expires = min(c.Expires, p.Expires)
	switch {
	case p.Binding != c.binding || p.Credential != c.credential:
		c.State = "changed"
		c.Reason = "线路、执行角色或凭据已变更"
	case p.Expires <= time.Now().Unix():
		c.State = "expired"
		c.Reason = "白名单回执已过期"
	case p.State != "confirmed" || p.Receipt == "" || p.Confirmed <= 0 || p.Confirmed > time.Now().Unix():
		c.Reason = "上游尚未确认或已撤销"
	case p.Boot != m.sdBoot():
		c.State = "recheck"
		c.Reason = "重启后须重新核对部署版本与撤销记录"
	default:
		var digests []string
		if err = tx.Table("sd_ip_address").Where("delivery=? AND version=? AND action=? AND revision=? AND owner='monitor'", d.ID, d.Version, action, p.Revision).Pluck("digest", &digests).Error; err != nil {
			return c, err
		}
		set := map[string]bool{}
		for _, v := range digests {
			set[v] = true
		}
		for _, ip := range e.Addresses {
			if !set[m.sdIPDigest(d, "monitor", ip)] {
				c.State = "partial"
				c.Reason = "上游未覆盖全部 Monitor 出口"
				return c, errSDNetwork
			}
		}
		c.Allowed = true
		c.Reason = "固定出口证明与上游回执已登记，实际来源须与上游逐次核对"
		return c, nil
	}
	return c, errSDNetwork
}

// Check a single action at its current checkpoint. A model lookup never
// grants the authority to read a ledger or to create a new task.
func (c sdNetCheck) applies(env, action, target, checkpoint, revision string, now int64) bool {
	return c.Allowed && c.Proof && c.State == "confirmed" && c.Policy > 0 &&
		env != "" && c.Environment == env && action != "" && c.Action == action &&
		target != "" && c.Target == target && checkpoint != "" && c.Checkpoint == checkpoint &&
		revision != "" && c.Revision == revision && c.Observed > 0 && c.Observed <= now &&
		c.Confirmed > 0 && c.Confirmed <= now && c.Expires > now
}

func (m *Monitor) sdNetworkSet(db *gorm.DB, d sdDelivery, actions ...string) ([]sdNetCheck, error) {
	var list []sdNetCheck
	if d.Protocol == "mock-v1" && m.sdSimulation() {
		return list, nil
	}
	for _, action := range actions {
		check, err := m.sdCheckNetwork(db, d, action)
		if err != nil {
			return nil, err
		}
		list = append(list, check)
	}
	return list, nil
}
