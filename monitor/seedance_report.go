package monitor

import (
	"encoding/json"
	"fmt"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
	"sort"
	"strings"
	"time"
)

func sdDiff(a, b sdRun) []string {
	var x, y sdSpec
	if json.Unmarshal([]byte(a.Summary), &x) != nil || json.Unmarshal([]byte(b.Summary), &y) != nil {
		return []string{"输入未知"}
	}
	fields := map[string]bool{"凭据或线路版本": a.Version != b.Version, "场景或素材": x.Kind != y.Kind || x.Asset != y.Asset, "分辨率": x.Resolution != y.Resolution, "时长": x.Duration != y.Duration, "音频": x.Audio != y.Audio, "复现范围": x.Partial != y.Partial, "付费归属": x.Payer != y.Payer}
	var diff []string
	for k, v := range fields {
		if v {
			diff = append(diff, k)
		}
	}
	sort.Strings(diff)
	return diff
}
func sdConclusion(a, b sdRun) string {
	if b.State == "failed" || b.State == "rejected" {
		return "复测仍失败"
	}
	if b.State != "succeeded" {
		return "无法验证，尚无成功终态"
	}
	if a.Version != b.Version {
		if !b.Artifact {
			return "替代版本生成成功，但缺少产物，原 Key 待验证"
		}
		return "替代版本生成成功并返回产物引用，原 Key 待验证"
	}
	if len(sdDiff(a, b)) != 0 || !b.Artifact {
		return "部分复现或缺少产物，无法确认恢复"
	}
	var s sdSpec
	if json.Unmarshal([]byte(b.Summary), &s) != nil || s.Partial || s.Asset != "" {
		return "替代素材或条件不同，仅部分复现"
	}
	if (a.State == "rejected" || a.State == "failed") && b.Created >= a.Created && s.Parent == a.ID && s.Mode == "retest" {
		return "同条件生成已恢复，交付与客户复测仍待确认"
	}
	return "缺少原失败或原条件复测证据，无法验证"
}

type sdStages struct {
	Query, Acceptance, Generation, Artifact, Delivery, Customer string
	Changes                                                     []string `json:"-"`
}

func sdAssessStages(db *gorm.DB, a, b sdRun, sim bool) (sdStages, string, error) {
	v := sdStages{Acceptance: "未证实", Query: "尚未查询", Generation: "未证实", Artifact: "未证实", Delivery: "未证实", Customer: "待客户复测"}
	// A local poll state (including a legacy external "accepted" row)
	// cannot establish receipt. Only count a validated upstream step.
	steps := func(filter string, dst *sdStep) error {
		return db.Table("sd_step").Where("run=? AND seq<=?", b.ID, b.Seq).Where(filter).Order("seq DESC").Limit(1).Find(dst).Error
	}
	var confirmed, query sdStep
	if err := steps("(phase='create' AND status IN ('accepted','rejected')) OR (phase='lookup' AND status IN ('queued','running','succeeded','failed','expired','cancelled') AND identifier<>'mismatch')", &confirmed); err != nil {
		return v, "", err
	}
	if err := steps("phase='lookup'", &query); err != nil {
		return v, "", err
	}
	if b.Mode == sdOnceMode && confirmed.Seq > 0 && confirmed.HTTP != 200 {
		confirmed = sdStep{}
		query.Status = "query_unknown"
	}
	switch {
	case query.Status == "network_blocked":
		v.Query = "网络授权待核，未发送"
	case query.Identifier == "mismatch":
		v.Query = "二级标识不匹配，结果未采信"
	case query.Status == "limited":
		v.Query = "查询限流"
	case query.Status == "query_unknown":
		v.Query = "结果未知"
	case query.Status == "query_error":
		v.Query = "查询错误"
	case query.Seq > 0:
		v.Query = "已查询"
	case b.State == "pending_lookup":
		v.Query = "待查询"
	}
	if confirmed.Status == "rejected" {
		v.Acceptance = "被拒绝"
	} else if confirmed.Seq > 0 {
		v.Acceptance = "已受理"
		switch confirmed.Status {
		case "succeeded":
			v.Generation = "已成功"
			v.Artifact = "缺少产物"
			if b.Artifact {
				v.Artifact = "已返回引用，未核验可取性"
			}
		case "failed", "expired", "cancelled":
			v.Generation = "未成功"
		default:
			v.Generation = "等待中"
		}
	}
	var step sdStep
	if err := steps("phase='probe'", &step); err != nil {
		return v, "", err
	}
	if step.Status == "available" && b.Artifact && step.Seq > confirmed.Seq && confirmed.Status == "succeeded" {
		v.Artifact = "核验时可取"
		v.Delivery = "客户下载及回调待确认"
	}
	if step.Status == "unavailable" && step.Seq > confirmed.Seq && confirmed.Status == "succeeded" {
		v.Artifact = "核验时不可取"
		v.Delivery = "交付异常待核"
	}
	if err := sdCustomerFeedback(db, b, &v); err != nil {
		return v, "", err
	}
	if err := sdProbeStages(db, b, step, &v); err != nil {
		return v, "", err
	}
	verdict := sdConclusion(a, b)
	if a.ID != "" {
		v.Changes = sdDiff(a, b)
		if !sim {
			delta, err := sdExecutionChanges(db, a, b)
			if err != nil {
				return v, "", err
			}
			v.Changes = append(v.Changes, delta...)
			if len(delta) > 0 {
				verdict = "仅部分复现，" + strings.Join(v.Changes, "、") + "，生成和交付分别核对"
				if a.Version != b.Version {
					verdict += "，原 Key 待验证"
				}
			}
		}
	}
	if a.Mode == "external" || b.Mode == "external" || a.Mode == sdOnceMode || b.Mode == sdOnceMode {
		verdict = "仅查询已授权任务，未执行同条件复测"
	}
	if sim {
		verdict = "模拟" + verdict
	}
	return v, strings.Join([]string{verdict, "受理" + v.Acceptance, "查询阶段" + v.Query, "生成" + v.Generation, "产物" + v.Artifact, "交付" + v.Delivery, v.Customer}, " · "), nil
}

// A later lookup or undated callback cannot resolve a failed delivery.
// Authorization has already selected the run's case and delivery version.
func sdCustomerFeedback(db *gorm.DB, r sdRun, v *sdStages) error {
	if r.ID == "" || r.CaseID == "" {
		return nil
	}
	q := func() *gorm.DB {
		return db.Table("sd_evidence AS e").Select("e.id,e.http,e.code,e.finding,e.identifier").Joins("JOIN sd_evidence_run l ON l.evidence=e.id").Where("e.case_id=? AND l.run=? AND e.version=? AND e.source='customer' AND e.observed>=? AND e.identifier<>'mismatch'", r.CaseID, r.ID, r.Version, r.Created)
	}
	var feedback sdEvidence
	if err := q().Limit(1).Find(&feedback).Error; err != nil || feedback.ID == "" {
		return err
	}
	v.Customer = "已有反馈，仍需核对复测条件"
	rows, err := q().Where("e.stage='callback'").Order("e.observed DESC,e.created DESC,e.rowid DESC").Rows()
	if err != nil {
		return err
	}
	defer rows.Close()
	note := ""
	for rows.Next() {
		var e sdEvidence
		if err = db.ScanRows(rows, &e); err != nil {
			return err
		}
		result, _ := sdCallback(e.HTTP, e.Code, e.Identifier, e.Finding)
		switch result {
		case "success":
			if note == "" {
				v.Delivery = "客户反馈回调成功，下载仍需核实"
			} else {
				v.Delivery = note
			}
			return nil
		case "failed":
			v.Delivery = "客户反馈回调失败" + note
			return nil
		case "conflict":
			note = "（回调 HTTP 与业务错误冲突，送达未证实）"
		case "unknown":
			if note == "" {
				note = "（后续回调结果未证实）"
			}
		}
	}
	if note != "" {
		v.Delivery = note
	}
	return rows.Err()
}
func (m *Monitor) sdCompare(c *gin.Context) {
	var in struct{ Before, After string }
	if !wbDecode(c, &in) {
		return
	}
	db := m.storeDB.WithContext(c.Request.Context())
	u := m.sdUser(c)
	a, _, err := m.sdRunByID(db, u, in.Before, "view")
	if err != nil {
		wbError(c, err)
		return
	}
	b, target, err := m.sdRunByID(db, u, in.After, "view")
	if err != nil {
		wbError(c, err)
		return
	}
	if a.CaseID != c.Param("id") || b.CaseID != a.CaseID || a.ID == b.ID {
		wbError(c, gorm.ErrRecordNotFound)
		return
	}
	stages, conclusion, err := sdAssessStages(db, a, b, target.Protocol == "mock-v1")
	wbResult(c, gin.H{"before": a, "after": b, "changes": stages.Changes, "stages": stages, "conclusion": conclusion}, err)
}
func (m *Monitor) sdReport(c *gin.Context) {
	var in struct {
		Audience, Delivery string
		Export             bool
	}
	if !wbDecode(c, &in) {
		return
	}
	if in.Audience != "customer" && in.Audience != "upstream" {
		wbError(c, errWBInvalid)
		return
	}
	u := m.sdUser(c)
	action := "view"
	if in.Export {
		action = "export"
	}
	db := m.storeDB.WithContext(c.Request.Context())
	k, d, err := m.sdCaseByID(db, u, c.Param("id"), action)
	if err != nil {
		wbError(c, err)
		return
	}
	if in.Delivery != "" && d.ID != in.Delivery {
		wbError(c, errWBConflict)
		return
	}
	var ev []sdEvidence
	if err = sdCaseEvidence(db, k.ID).Limit(10).Find(&ev).Error; err != nil {
		wbError(c, err)
		return
	}
	stamp := time.Unix(k.Occurred, 0).UTC().Format(time.RFC3339)
	text := fmt.Sprintf("关于 %s 的 %s 反馈，已登记排查。影响范围按反馈为%s。尚未确认真实线路恢复，请保留错误时间和操作步骤。新建视频可能产生费用，须另行确认。", stamp, k.Operation, k.Impact)
	if in.Audience == "upstream" {
		text = fmt.Sprintf("案例 %s · %s · %s · %s · %s v%d。请核查鉴权、项目权限、任务处理及变更时间，反馈依据和复测条件。", k.ID, stamp, k.Operation, d.Provider, d.Model, d.Version)
		for _, e := range ev {
			operation := "原始案例"
			if e.RunID != "" {
				operation = "操作 " + e.RunID[:min(12, len(e.RunID))]
			}
			response := ""
			if e.HTTP != nil {
				response = fmt.Sprintf(" HTTP %d", *e.HTTP)
			}
			if e.Code != "" {
				response += " " + sdPublicCode(e.Code)
			}
			text += fmt.Sprintf("\n%s %s %s%s · %s · v%d · %s · 证据 %s", time.Unix(e.Observed, 0).UTC().Format(time.RFC3339), e.Source, e.Stage, response, e.Finding, e.Version, operation, e.ID[:min(8, len(e.ID))])
		}
		var runs []sdRun
		if err = db.Table("sd_run").Where("case_id=?", k.ID).Order("created DESC,rowid DESC").Limit(2).Find(&runs).Error; err != nil {
			wbError(c, err)
			return
		}
		if len(runs) == 1 {
			stages, _, e := sdAssessStages(db, sdRun{}, runs[0], d.Protocol == "mock-v1")
			if e != nil {
				wbError(c, e)
				return
			}
			text += fmt.Sprintf("\n操作阶段 · 查询%s，生成%s，产物%s，交付%s。", stages.Query, stages.Generation, stages.Artifact, stages.Delivery)
		}
		if len(runs) == 2 {
			parent, e := sdParentRun(db, runs[0])
			if e != nil {
				wbError(c, e)
				return
			}
			if parent.ID != "" {
				runs[1] = parent
			}
			assessed, outcome, e := sdAssessStages(db, runs[1], runs[0], d.Protocol == "mock-v1")
			if e != nil {
				wbError(c, e)
				return
			}
			text += fmt.Sprintf("\n核对结果 · %s，变化 %v。", outcome, assessed.Changes)
		}
		for _, r := range runs {
			network, e := sdNetworkReport(db, r, true)
			if e != nil {
				wbError(c, e)
				return
			}
			text += network
			text += fmt.Sprintf("\n操作记录 v%d · %s · %s，请核对实际线路。", r.Version, r.Mode, r.State)
		}
	}
	if in.Audience == "customer" {
		summary, e := sdCustomerSummary(db, k.ID, d.Protocol == "mock-v1")
		if e != nil {
			wbError(c, e)
			return
		}
		text += summary
	}
	if in.Export {
		err = m.wbWrite(c.Request.Context(), func(tx *gorm.DB) error {
			if e := m.authorizeSeedance(tx, u, d.Customer, "export"); e != nil {
				return e
			}
			return sdAudit(tx, u, d.Customer, "export:"+in.Audience, k.ID, k.Version)
		})
		if err != nil {
			wbError(c, err)
			return
		}
		c.Header("Content-Disposition", "attachment; filename=seedance-report.txt")
		c.Data(200, "text/plain; charset=utf-8", []byte(text))
		return
	}
	c.JSON(200, gin.H{"draft": text})
}
func (m *Monitor) sdTrace(c *gin.Context) {
	var in struct {
		Evidence, Reason string
		Version          int64
	}
	if !wbDecode(c, &in) {
		return
	}
	if !sdSafeLabel(in.Reason) {
		wbError(c, errWBInvalid)
		return
	}
	u := m.sdUser(c)
	var ids []string
	err := m.wbWrite(c.Request.Context(), func(tx *gorm.DB) error {
		k, d, e := m.sdCaseByID(tx, u, c.Param("id"), "trace")
		if e != nil {
			return e
		}
		var row struct {
			Trace   string
			Version int64
		}
		if e = tx.Table("sd_evidence").Where("case_id=? AND id=?", k.ID, in.Evidence).Take(&row).Error; e != nil {
			return e
		}
		if row.Version != in.Version || row.Version <= 0 {
			return errWBConflict
		}
		d, e = m.sdGet(tx, u, d.ID, row.Version, "trace")
		if e != nil {
			return e
		}
		v, e := m.sdOpen(d, "trace:"+in.Evidence, row.Trace)
		if e != nil || json.Unmarshal([]byte(v), &ids) != nil {
			return errWBForbidden
		}
		return sdAudit(tx, u, d.Customer, "trace:"+in.Reason, in.Evidence, row.Version)
	})
	wbResult(c, gin.H{"references": ids}, err)
}

func sdNetworkReport(db *gorm.DB, r sdRun, internal bool) (string, error) {
	var items []sdNetHistory
	if err := sdHistory(db, r.ID, &items); err != nil {
		return "", err
	}
	var b strings.Builder
	if len(items) == 0 {
		b.WriteString("\n未验证网络。")
	}
	for _, v := range items {
		status := map[string]string{"verified": "已收到有效响应", "response": "已收到响应", "not_sent": "未发送，网络授权待核", "dispatch_unknown": "是否送达待核", "authorized": "预检通过，未证明实际调用"}[v.Decision]
		if internal {
			fmt.Fprintf(&b, "\n%s · %s · %s · 检查点 %s · 出口 %s %s · 放行 v%d · %s · %s", v.Env, v.Action, v.Target, v.Checkpoint, v.Mask, v.Revision, v.Policy, status, time.Unix(v.At, 0).UTC().Format(time.RFC3339))
		} else {
			fmt.Fprintf(&b, "\n操作 %s · %s", v.Action, status)
		}
	}
	var steps []sdStep
	if err := sdReadSteps(db, r, 100, &steps); err != nil {
		return "", err
	}
	for _, step := range steps {
		if r.Mode == sdOnceMode && step.Phase == "lookup" {
			if step.HTTP/100 == 2 && step.HTTP != 200 {
				step.Status = "query_unknown"
			}
			fmt.Fprintf(&b, "\n单次鉴权 GET · %s · 上游所见出口 IPv4 待核实", sdStepSummary(step))
		} else if step.Phase == "probe_lookup" || step.Phase == "probe" {
			method := "HEAD"
			if step.Phase == "probe_lookup" {
				method = "GET"
			}
			fmt.Fprintf(&b, "\n产物核验 %s · %s · %s · %d ms", method, time.Unix(step.At, 0).UTC().Format(time.RFC3339), sdStepSummary(step), step.ElapsedMS)
		} else if reason := sdStepReason(step); reason != "" {
			fmt.Fprintf(&b, "\n%s · %s", step.Phase, reason)
		}
	}
	return b.String(), nil
}

func sdCustomerSummary(db *gorm.DB, id string, sim bool) (string, error) {
	var run sdRun
	if err := db.Table("sd_run").Where("case_id=?", id).Order("created DESC,rowid DESC").Limit(1).Find(&run).Error; err != nil {
		return "", err
	}
	if run.ID == "" {
		return "离线登记，未验证网络。", nil
	}
	parent, err := sdParentRun(db, run)
	if err != nil {
		return "", err
	}
	stages, outcome, err := sdAssessStages(db, parent, run, sim)
	if err != nil {
		return "", err
	}
	network, err := sdNetworkReport(db, run, false)
	if err != nil {
		return "", err
	}
	mode := "记录"
	if sim {
		mode = "模拟"
	}
	if parent.ID != "" {
		network += "\n复测核对 · " + outcome + " · 变化 " + strings.Join(stages.Changes, "、")
	}
	return network + fmt.Sprintf("\n%s v%d · 生成%s，产物%s，交付%s。%s。", mode, run.Version, stages.Generation, stages.Artifact, stages.Delivery, stages.Customer), nil
}
