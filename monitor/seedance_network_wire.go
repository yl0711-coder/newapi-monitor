package monitor

import (
	"context"
	"errors"
	"gorm.io/gorm"
	"net/http"
	"strings"
	"time"
)

type sdWireGuard struct {
	m                      *Monitor
	inner                  http.RoundTripper
	run                    sdRun
	delivery               sdDelivery
	checks                 []sdNetCheck
	task, action, contract string
}

func sdSaveNetworkEvidence(tx *gorm.DB, id string, seq int64, c sdNetCheck, decision string) error {
	return tx.Exec("INSERT INTO sd_network_evidence VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)", id, seq, c.Action, c.Environment, c.Checkpoint, c.Target, c.Route, c.Revision, c.Policy, c.binding, c.identity, c.Mask, decision, time.Now().Unix()).Error
}
func sdBindNetwork(tx *gorm.DB, id string, checks []sdNetCheck) error {
	for _, check := range checks {
		if err := sdSaveNetworkEvidence(tx, id, 0, check, "authorized"); err != nil {
			return err
		}
	}
	return nil
}

func sdOriginalNetwork(tx *gorm.DB, id string, checks []sdNetCheck) error {
	for _, c := range checks {
		if c.Action == "probe" {
			continue
		}
		var key string
		if err := tx.Raw("SELECT identity FROM sd_network_evidence WHERE run=? AND seq=0 AND action=?", id, c.Action).Scan(&key).Error; err != nil {
			return err
		}
		if key == "" || key != c.identity {
			return errSDNetwork
		}
	}
	return nil
}

func (m *Monitor) sdGuardClient(base *http.Client, r sdRun, d sdDelivery, task, action string, p sdContract, checks []sdNetCheck) *http.Client {
	if base == nil || base.Transport == nil {
		return nil
	}
	client := *base
	client.Transport = &sdWireGuard{m: m, inner: base.Transport, run: r, delivery: d, checks: checks, task: task, action: action, contract: wbDigest(m.cfg.Seedance.Secret, wbJSON(p))}
	return &client
}

func (g *sdWireGuard) authorize(ctx context.Context, req *http.Request) (string, error) {
	if req.URL == nil || req.URL.Scheme != "https" || req.URL.User != nil || req.URL.Opaque != "" || req.Host != "" && req.Host != req.URL.Host {
		return "", errSDNetwork
	}
	if g.action == "lookup" && (g.task == "" || g.task == "." || req.URL.String() != sdArkPath+"/"+g.task) ||
		g.action == "create" && req.URL.String() != sdArkPath {
		return "", errSDNetwork
	}
	m, r := g.m, g.run
	cfg := m.cfg.Seedance
	u := sdUser{Actor: r.Actor, Env: cfg.Environment, Root: g.action == "create"}
	var key string
	// Serialize admission with revocation. Never hold the shared writer
	// across DNS, TLS, response reads or provider execution.
	err := m.wbWrite(ctx, func(tx *gorm.DB) error {
		action := "query"
		if g.action == "create" {
			action = "create"
		} else if g.action == "probe" {
			action = "probe"
		}
		live, d, err := m.sdRunByID(tx, u, r.ID, action)
		if err != nil || live.Mode != r.Mode || live.Actor != r.Actor || live.Seq != r.Seq || d.ID != g.delivery.ID || d.Version != g.delivery.Version || !cfg.Query {
			return errSDNetwork
		}
		if g.action == "create" && (!cfg.Create || live.State != "dispatching" || r.Expires <= time.Now().Unix() || req.Method != "POST") {
			return errSDNetwork
		}
		if g.action == "create" {
			var reserved bool
			if err = tx.Raw("SELECT EXISTS(SELECT 1 FROM sd_budget_hold WHERE run=? AND env=? AND state='held' AND amount>0 AND period=?)", r.ID, u.Env, time.Now().Unix()/86400).Scan(&reserved).Error; err != nil || !reserved {
				return errSDNetwork
			}
		}
		if g.action != "create" && live.Task != r.Task || g.action == "probe" && (!cfg.Probe || live.State != "succeeded" || !live.Artifact || req.Method != "HEAD") {
			return errSDNetwork
		}
		if g.action == "lookup" && len(g.checks) > 1 && (live.State != "succeeded" || !cfg.Probe || m.authorizeSeedance(tx, u, d.Customer, "probe") != nil) {
			return errSDNetwork
		}
		if g.action == "lookup" && len(g.checks) == 1 && (live.Lease == "" || live.Lease != r.Lease || !sdPollable(live.State)) {
			return errSDNetwork
		}
		if r.Mode == sdOnceMode && (g.action != "lookup" || r.Seq != 0 || r.NextPoll != 0 || live.NextPoll != 0) {
			return errSDNetwork
		}
		if g.action == "lookup" && req.Method != "GET" {
			return errSDNetwork
		}
		p, ok := m.sdContractFor(d)
		if !ok || g.contract != wbDigest(cfg.Secret, wbJSON(p)) || !sdAllowedTask(p, r, g.task) {
			return errSDNetwork
		}
		if err = m.authorizeSeedance(tx, u, d.Customer, "query"); err != nil {
			return err
		}
		var selected sdNetCheck
		for _, expected := range g.checks {
			c, e := m.sdCheckNetwork(tx, d, expected.Action)
			if e != nil || c.binding != expected.binding || c.Policy != expected.Policy {
				return errSDNetwork
			}
			if c.Action == g.action {
				selected = c
			}
		}
		if selected.Route != "direct" || !selected.applies(u.Env, g.action, req.URL.Host, selected.Checkpoint, p.Routes[g.action], time.Now().Unix()) {
			return errSDNetwork
		}
		if g.action == "lookup" && len(g.checks) == 1 && live.Deadline <= time.Now().Unix() {
			return errSDNetwork
		}
		if g.action != "probe" {
			var cipher string
			if err = tx.Raw("SELECT cipher FROM sd_credential_version WHERE delivery=? AND version=? AND purpose='model' AND key_version=? AND revoked=0", d.ID, d.Version, p.KeyVersion).Scan(&cipher).Error; err != nil {
				return err
			}
			key, err = m.sdOpen(d, "model", cipher)
			if err != nil || len(key) < 8 || strings.ContainsAny(key, " \r\n\t") {
				return errSDNetwork
			}
		}
		return sdSaveNetworkEvidence(tx, r.ID, r.Seq+1, selected, "dispatch_unknown")
	})
	return key, err
}

func (g *sdWireGuard) RoundTrip(req *http.Request) (*http.Response, error) {
	key, err := g.authorize(req.Context(), req)
	if err != nil {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, errSDNetwork
	}
	r := req.Clone(req.Context())
	if key != "" {
		r.Header.Set("Authorization", "Bearer "+key)
	}
	return g.inner.RoundTrip(r)
}

func sdWireFailure(err error, state string) sdResult {
	if errors.Is(err, errSDNetwork) {
		return sdResult{Status: "network_blocked", Code: "NetworkAuthorizationPending"}
	}
	return sdResult{Status: state, Code: sdNetworkFailure(err)}
}

type sdNetHistory struct {
	Seq, At, Policy                                                  int64
	Env, Action, Target, Route, Checkpoint, Mask, Revision, Decision string
}

// Project historical one-shot decisions through the same contract without
// altering the original step, including its actual HTTP status.
const sdVerifiedMode = `(r.mode<>? OR EXISTS(SELECT 1 FROM sd_step s WHERE s.run=n.run AND s.seq=n.seq
 AND s.phase='lookup' AND s.http=200 AND s.identifier<>'mismatch'
 AND ((s.status IN ('queued','running','succeeded') AND s.code='')
 OR (s.status IN ('failed','expired','cancelled') AND s.code IN ('','TaskFailed','ContentRejected')))))`

func sdHistory(db *gorm.DB, id string, rows *[]sdNetHistory) error {
	return db.Raw(`SELECT n.seq,n.at,n.policy,n.env,n.action,n.target,n.route,n.checkpoint,n.mask,n.revision,
 CASE WHEN n.decision='verified' AND NOT `+sdVerifiedMode+` THEN 'response' ELSE n.decision END decision
 FROM sd_network_evidence n LEFT JOIN sd_run r ON r.id=n.run
 WHERE n.run=? ORDER BY n.seq DESC,n.action LIMIT 50`, sdOnceMode, id).Scan(rows).Error
}
func (m *Monitor) sdFinishNetwork(tx *gorm.DB, r sdRun, d sdDelivery, phase string, res sdResult) error {
	seq := r.Seq + 1
	if phase == "probe" && res.lookupResult != nil {
		if err := m.sdFinishNetwork(tx, r, d, "lookup", *res.lookupResult); err != nil {
			return err
		}
	}
	if phase == "probe" && res.lookupResult != nil && !res.headAttempted {
		return nil // No HEAD request was admitted. Its status lives on the probe step.
	}
	if res.Status == "network_blocked" {
		var admitted int64
		if err := tx.Table("sd_network_evidence").Where("run=? AND seq=? AND action=?", r.ID, seq, phase).Count(&admitted).Error; err != nil {
			return err
		}
		if admitted > 0 {
			return errWBConflict
		}
		c, _ := m.sdCheckNetwork(tx, d, phase)
		if err := sdSaveNetworkEvidence(tx, r.ID, seq, c, "not_sent"); err != nil {
			return err
		}
		if phase == "create" {
			return wbChanged(tx.Exec("UPDATE sd_budget_hold SET state='released',proof='network-not-sent' WHERE run=? AND state='held'", r.ID))
		}
		return nil
	}
	verdict := "dispatch_unknown"
	if res.HTTP > 0 {
		verdict = "response"
	}
	if r.Mode == sdOnceMode {
		if phase == "lookup" && sdOnceVerified(res) {
			verdict = "verified"
		}
	} else if res.HTTP/100 == 2 && res.Identifier != "mismatch" && (res.Status == "accepted" || res.Status == "available" || res.Task != "" && res.Status != "query_error" && res.Status != "query_unknown") {
		verdict = "verified"
	}
	return tx.Exec("UPDATE sd_network_evidence SET decision=? WHERE run=? AND seq=? AND action=? AND decision='dispatch_unknown'", verdict, r.ID, seq, phase).Error
}
