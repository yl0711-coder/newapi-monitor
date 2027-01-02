package monitor

import (
	"fmt"
	"gorm.io/gorm"
)

func (m *Monitor) sdRecordProbeLookup(tx *gorm.DB, d sdDelivery, r sdRun, x sdResult) error {
	trace, err := m.sdSeal(d, "probe-lookup:"+r.ID+":"+wbJSON(r.Seq+1), x.RequestID)
	if err != nil {
		return err
	}
	return tx.Exec("INSERT INTO sd_probe_lookup VALUES(?,?,?,?,?,?,?,?,?)", r.ID, r.Seq+1, x.observed, x.Status, x.HTTP, sdPublicCode(x.Code), trace, x.elapsed, x.Identifier).Error
}

// Keep the original public sequence (and its concurrency fence). Both requests
// have independent times, results and trace envelopes within that operation.
func sdReadSteps(db *gorm.DB, r sdRun, n int, steps *[]sdStep) error {
	return db.Raw(`SELECT seq,at,phase,status,http,code,elapsed_ms,identifier FROM (
 SELECT seq,at,phase,status,http,code,elapsed_ms,identifier,0 ord FROM sd_step WHERE run=? AND seq<=?
 UNION ALL SELECT seq,at,'probe_lookup',status,http,code,elapsed_ms,identifier,1 FROM sd_probe_lookup WHERE run=? AND seq<=?
 ) ORDER BY seq DESC,ord DESC LIMIT ?`, r.ID, r.Seq, r.ID, r.Seq, n).Scan(steps).Error
}

func sdProbeStages(db *gorm.DB, r sdRun, step sdStep, v *sdStages) error {
	if step.Seq == 0 {
		return nil
	}
	var lookup sdStep
	if err := db.Table("sd_probe_lookup").Where("run=? AND seq=?", r.ID, step.Seq).Limit(1).Find(&lookup).Error; err != nil {
		return err
	}
	if lookup.Seq == 0 {
		return nil
	}
	lookup.Phase = "probe_lookup"
	if step.Status == "not_executed" {
		v.Artifact = "已返回引用，HEAD 尚未执行"
		v.Query = "产物前置 GET " + sdStepSummary(lookup)
	} else if step.Status == "network_blocked" {
		v.Artifact = "HEAD 网络授权待核，未发送"
	}
	return nil
}
func sdStepSummary(s sdStep) string {
	code := ""
	if s.HTTP > 0 {
		code = fmt.Sprintf("HTTP %d ", s.HTTP)
	}
	if s.Code != "" {
		code += sdPublicCode(s.Code) + " "
	}
	return code + s.Status + " " + sdStepReason(s)
}
