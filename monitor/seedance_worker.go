package monitor

import (
	"context"
	"errors"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
	"strings"
	"time"
)

type sdStep struct {
	Reason                          string `gorm:"-"`
	Seq, At, ElapsedMS              int64
	Phase, Status, Code, Identifier string
	HTTP                            int
}

func (m *Monitor) sdFinish(r sdRun, d sdDelivery, phase string, res sdResult, start time.Time) error {
	now := time.Now().Unix()
	next, deadline := int64(0), r.Deadline
	task := r.Task
	state := res.Status
	if phase == "lookup" && state == "network_blocked" {
		state = "paused"
	}
	artifact := res.Artifact
	if phase == "create" && state == "accepted" {
		sealed, err := m.sdSeal(d, "task:"+r.ID, res.Task)
		if err != nil {
			return err
		}
		task = sealed
		deadline = now + 900
	}
	if phase == "lookup" && (state == "paused" || state == "limited" || state == "query_unknown" || state == "query_error") {
		artifact = r.Artifact
	}
	if phase == "probe" {
		state = r.State
		artifact = r.Artifact
	}
	if r.Mode != sdOnceMode && sdPollable(state) {
		next = now + min(int64(30), 5*(r.Seq+1))
	}
	elapsed := time.Since(start).Milliseconds()
	at := now
	if phase == "probe" && res.lookupResult != nil {
		at, elapsed = res.observed, res.elapsed
		if !res.headAttempted {
			at, elapsed = now, 0
			res.Status, res.HTTP, res.Code, res.Identifier, res.RequestID = "not_executed", 0, "", "", ""
		}
	}
	trace, err := m.sdSeal(d, "request:"+r.ID+":"+wbJSON(r.Seq+1), res.RequestID)
	if err != nil {
		return err
	}
	return m.wbWrite(context.Background(), func(tx *gorm.DB) error {
		if err := wbChanged(tx.Exec("UPDATE sd_run SET state=?,task=?,next_poll=?,deadline=?,lease='',seq=seq+1,artifact=? WHERE id=? AND state=? AND seq=? AND lease=?", state, task, next, deadline, artifact, r.ID, r.State, r.Seq, r.Lease)); err != nil {
			return err
		}
		if d.Protocol == "ark-v3" {
			if phase == "probe" && res.lookupResult != nil {
				if err := m.sdRecordProbeLookup(tx, d, r, *res.lookupResult); err != nil {
					return err
				}
			}
			if err := m.sdFinishNetwork(tx, r, d, phase, res); err != nil {
				return err
			}
		}
		if phase == "create" && res.Status == "rejected" && d.Protocol == "mock-v1" {
			if err := tx.Exec("UPDATE sd_budget_hold SET state='released',proof='mock-rejection' WHERE run=?", r.ID).Error; err != nil {
				return err
			}
		}
		if phase == "lookup" && d.Protocol == "mock-v1" && !sdPollable(state) {
			if err := tx.Exec("UPDATE sd_budget_hold SET state='settled',proof='mock-terminal' WHERE run=? AND state='held'", r.ID).Error; err != nil {
				return err
			}
		}
		return tx.Exec("INSERT INTO sd_step VALUES(?,?,?,?,?,?,?,?,?,?)", r.ID, r.Seq+1, at, phase, res.Status, res.HTTP, res.Code, trace, elapsed, res.Identifier).Error
	})
}
func (m *Monitor) sdPoll(ctx context.Context, id string, now int64) error {
	var r sdRun
	var d sdDelivery
	var task string
	var adapter seedanceProvider
	err := m.wbWrite(ctx, func(tx *gorm.DB) error {
		r = sdRun{}
		if err := tx.Table("sd_run").Where("id=? AND mode<>'verify_once' AND next_poll<=?", id, now).Take(&r).Error; err != nil {
			return err
		}
		if r.State == "dispatching" {
			return errWBConflict
		}
		if !sdPollable(r.State) {
			return errWBConflict
		}
		if r.Lease != "" {
			// A previous polling worker lost its response after admission.
			// Preserve that attempt and never reuse its step for a new read.
			var lost bool
			if e := tx.Raw("SELECT EXISTS(SELECT 1 FROM sd_network_evidence WHERE run=? AND seq=? AND action='lookup' AND decision='dispatch_unknown')", r.ID, r.Seq+1).Scan(&lost).Error; e != nil {
				return e
			}
			if lost {
				if e := tx.Exec("INSERT INTO sd_step VALUES(?,?,?,?,?,0,'','',0,'')", id, r.Seq+1, now, "lookup", "query_unknown").Error; e != nil {
					return e
				}
				return wbChanged(tx.Exec("UPDATE sd_run SET state='query_unknown',seq=seq+1,next_poll=?,lease='' WHERE id=? AND seq=? AND lease=?", now+5, id, r.Seq, r.Lease))
			}
		}
		u := sdUser{Actor: r.Actor, Env: m.cfg.Seedance.Environment}
		var e error
		r, d, e = m.sdRunByID(tx, u, id, "query")
		if e == nil {
			task, e = m.sdOpen(d, "task:"+id, r.Task)
		}
		if e == nil {
			r.Lease = wbID()
			adapter, e = m.sdExecution(tx, d, r, task, false)
		}
		if errors.Is(e, errSDNetwork) && r.Deadline > now {
			check, _ := m.sdCheckNetwork(tx, d, "lookup")
			if err := sdSaveNetworkEvidence(tx, id, r.Seq+1, check, "not_sent"); err != nil {
				return err
			}
			if err := tx.Exec("INSERT INTO sd_step VALUES(?,?,?,?,?,0,'NetworkAuthorizationPending','',0,'')", id, r.Seq+1, now, "lookup", "network_blocked").Error; err != nil {
				return err
			}
			task = ""
			return wbChanged(tx.Exec("UPDATE sd_run SET state='paused',seq=seq+1,next_poll=0,lease='' WHERE id=? AND seq=? AND state=?", id, r.Seq, r.State))
		}
		if e != nil || r.Deadline <= now {
			state := "paused"
			if r.Deadline <= now {
				state = "wait_timeout"
			}
			task = ""
			return wbChanged(tx.Exec("UPDATE sd_run SET state=?,next_poll=0,lease='' WHERE id=? AND seq=? AND state=?", state, id, r.Seq, r.State))
		}
		return wbChanged(tx.Exec("UPDATE sd_run SET lease=?,next_poll=? WHERE id=? AND next_poll<=? AND seq=? AND state=?", r.Lease, now+30, id, now, r.Seq, r.State))
	})
	if err != nil || task == "" {
		return err
	}
	return m.sdLookupTask(ctx, r, d, task, adapter)
}

func (m *Monitor) sdLookupTask(ctx context.Context, r sdRun, d sdDelivery, task string, adapter seedanceProvider) error {
	if task == "" || adapter == nil {
		return errWBForbidden
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	res := adapter.GetTask(ctx, d, task, m.sdIdentifier(d))
	// Error envelopes (especially HTTP 429) need not echo a task.
	// Never accept a different task or evidence of success without a matching ID.
	errorOnly := res.Task == "" && !res.Artifact && (res.Status == "network_blocked" || res.Status == "limited" || res.Status == "query_unknown" || res.Status == "query_error")
	if res.Identifier == "mismatch" {
		res = sdResult{Status: "query_unknown", HTTP: res.HTTP, RequestID: res.RequestID, Identifier: "mismatch"}
	} else if res.Task != task && !errorOnly {
		res = sdResult{Status: "query_unknown", HTTP: res.HTTP, RequestID: res.RequestID}
	}
	if r.Mode == sdOnceMode && !sdOnceVerified(res) && res.HTTP/100 == 2 && res.Status != "query_error" {
		res.Task, res.Status, res.Artifact = "", "query_unknown", false
	}
	if d.Protocol == "mock-v1" && (res.Status == "succeeded" || res.Status == "failed") && r.Seq < 3 {
		res.Artifact = false
		res.Code = ""
		res.Status = []string{"queued", "queued", "running"}[r.Seq]
	}
	return m.sdFinish(r, d, "lookup", res, start)
}
func (m *Monitor) resumePolls(ctx context.Context) {
	for waitSourceLifecycle(ctx, 5*time.Second) {
		m.sdPollDue(ctx, time.Now().Unix())
	}
}
func (m *Monitor) sdPollDue(ctx context.Context, now int64) {
	if !m.sdSimulation() && !m.sdLive() || !m.cfg.Seedance.Query {
		return
	}
	var due []struct{ ID, State string }
	q := "SELECT r.id,r.state FROM sd_run r JOIN sd_case c ON c.id=r.case_id JOIN sd_delivery d ON d.id=c.delivery WHERE d.env=? AND r.state IN ('dispatching','pending_lookup','accepted','queued','running','limited','query_unknown') AND r.mode<>'verify_once' AND r.next_poll<=? ORDER BY r.next_poll LIMIT 8"
	if m.storeDB.WithContext(ctx).Raw(q, m.cfg.Seedance.Environment, now).Scan(&due).Error != nil {
		return
	}
	for _, v := range due {
		if v.State == "dispatching" {
			_ = m.wbWrite(ctx, func(tx *gorm.DB) error {
				return tx.Exec("UPDATE sd_run SET state='unknown',next_poll=0 WHERE id=? AND state='dispatching' AND next_poll<=?", v.ID, now).Error
			})
		} else {
			_ = m.sdPoll(ctx, v.ID, now)
		}
	}
}
func (m *Monitor) sdControl(c *gin.Context) {
	var in struct {
		Version, Seq int64
		CaseID       string
	}
	if !wbDecode(c, &in) {
		return
	}
	m.sdChangeWait(c, c.Param("id"), in.CaseID, in.Version, in.Seq)
}
func (m *Monitor) sdLookup(c *gin.Context) {
	var in struct {
		Run, External, Delivery string
		VerifyOnce              bool
		Version, Seq            int64
	}
	if !wbDecode(c, &in) {
		return
	}
	if in.External != "" {
		if in.Run != "" {
			wbError(c, errWBInvalid)
			return
		}
		m.sdExternal(c, in.Delivery, in.External, in.Version, in.VerifyOnce)
		return
	}
	if in.VerifyOnce {
		wbError(c, errWBInvalid)
		return
	}
	m.sdChangeWait(c, in.Run, c.Param("id"), in.Version, in.Seq)
}
func (m *Monitor) sdChangeWait(c *gin.Context, id, caseID string, v, seq int64) {
	probe := strings.HasSuffix(c.FullPath(), "/probe")
	stop := strings.HasSuffix(c.FullPath(), "/stop-wait")
	action := "query"
	if probe {
		action = "probe"
	}
	if !m.cfg.Seedance.Query {
		wbError(c, errWBForbidden)
		return
	}
	var r sdRun
	var d sdDelivery
	var task string
	var adapter seedanceProvider
	u := m.sdUser(c)
	err := m.wbWrite(c.Request.Context(), func(tx *gorm.DB) error {
		var err error
		r, d, err = m.sdRunByID(tx, u, id, action)
		if err != nil {
			return err
		}
		if caseID != "" && r.CaseID != caseID {
			return gorm.ErrRecordNotFound
		}
		if r.Mode == sdOnceMode {
			return errWBForbidden
		}
		if v != r.Version || seq != r.Seq || r.Task == "" || r.Actor != u.Actor {
			return errWBConflict
		}
		task, err = m.sdOpen(d, "task:"+r.ID, r.Task)
		if err != nil {
			return err
		}
		if !stop && !probe && d.Protocol == "ark-v3" {
			if _, err = m.sdExecution(tx, d, r, task, false); err != nil {
				return err
			}
		}
		if probe {
			adapter, err = m.sdExecution(tx, d, r, task, true)
			if err != nil {
				return err
			}
			if r.State != "succeeded" || !r.Artifact && d.Protocol != "mock-v1" {
				return errWBConflict
			}
		} else {
			state := "pending_lookup"
			now := time.Now().Unix()
			next := now
			if stop {
				if !sdPollable(r.State) {
					return errWBConflict
				}
				state = "stopped"
				next = 0
			} else if sdPollable(r.State) || r.Created+7*86400 <= now {
				return errWBConflict
			}
			if err = wbChanged(tx.Exec("UPDATE sd_run SET state=?,lease='',seq=seq+1,next_poll=?,deadline=? WHERE id=? AND seq=?", state, next, now+900, r.ID, seq)); err != nil {
				return err
			}
			if err = tx.Exec("INSERT INTO sd_step VALUES(?,?,?,?,?,0,'','',0,'')", id, seq+1, now, "local", state).Error; err != nil {
				return err
			}
		}
		return sdAudit(tx, u, d.Customer, c.FullPath(), r.ID, v)
	})
	if err == nil && probe {
		start := time.Now()
		ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
		defer cancel()
		res := adapter.ProbeArtifact(ctx, d, task)
		err = m.sdFinish(r, d, "probe", res, start)
	}
	wbResult(c, gin.H{"id": id}, err)
}
func (m *Monitor) sdProgress(c *gin.Context) {
	db := m.storeDB.WithContext(c.Request.Context())
	r, d, err := m.sdRunByID(db, m.sdUser(c), c.Param("id"), "view")
	if err != nil {
		wbError(c, err)
		return
	}
	var steps []sdStep
	err = sdReadSteps(db, r, 50, &steps)
	if err != nil {
		wbError(c, err)
		return
	}
	parent, err := sdParentRun(db, r)
	if err != nil {
		wbError(c, err)
		return
	}
	stages, verdict, err := sdAssessStages(db, parent, r, d.Protocol == "mock-v1")
	if parent.ID == "" {
		verdict = ""
	}
	if err != nil {
		wbError(c, err)
		return
	}
	for i, step := range steps {
		steps[i].Reason = sdStepReason(step)
	}
	var network []sdNetHistory
	err = sdHistory(db, r.ID, &network)
	wbResult(c, gin.H{"run": r, "network": network, "steps": steps, "changes": stages.Changes, "conclusion": verdict, "stages": stages, "target": d, "source": d.Provider, "expired": !sdFresh(r.Created)}, err)
}

func sdStepReason(s sdStep) string {
	switch {
	case s.Identifier == "mismatch":
		return "二级标识不匹配，未采信结果"
	case s.Phase == "lookup" && s.Status == "query_unknown" && s.HTTP/100 == 2 && s.HTTP != 200:
		return "查询返回非约定状态，未确认鉴权"
	case s.Phase == "probe" && s.Status == "not_executed":
		return "HEAD 尚未执行，未核验产物可取性"
	case s.Phase == "probe" && s.HTTP == 429:
		return "产物核验受限"
	case s.Phase == "probe_lookup" && s.HTTP == 403:
		if s.Code == "IPRestriction" {
			return "产物前置查询被拒，明确返回 IP 限制"
		}
		if msg := sdDiagnosticReason(s.Code); msg != "" {
			return "产物前置查询被拒，" + msg
		}
		return "产物前置查询被拒，限制原因待核"
	case s.Phase == "probe" && s.HTTP == 403:
		return "产物访问被拒，生成状态不变"
	case s.Status == "failed" && s.Phase == "lookup" && s.HTTP/100 == 2:
		return "查询成功，任务生成失败"
	case s.Code == "ConcurrencyLimitExceeded" && s.HTTP == 429:
		return "并发上限"
	case s.HTTP == 429 && (s.Phase == "lookup" || s.Phase == "probe_lookup"):
		return "查询限流"
	case s.HTTP == 429 && s.Phase == "create":
		return "创建限流，频率与并发须分别核查"
	case s.HTTP == 403 && sdDiagnosticReason(s.Code) == "":
		return "访问被拒，限制原因待核"
	case s.Code == "RateLimitExceeded":
		return "请求频率受限"
	}
	return sdDiagnosticReason(s.Code)
}
