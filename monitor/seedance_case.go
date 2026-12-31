package monitor

import (
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
	"slices"
	"strings"
	"time"
)

type sdCase struct {
	ID, Delivery, Zone, Operation, Impact, Expected string
	Version, Occurred, LastOK, Created              int64
}

func (m *Monitor) sdCaseByID(db *gorm.DB, u sdUser, id, action string) (sdCase, sdDelivery, error) {
	var k sdCase
	if err := db.Table("sd_case").Where("id=?", id).Take(&k).Error; err != nil {
		return k, sdDelivery{}, err
	}
	d, err := m.sdGet(db, u, k.Delivery, k.Version, action)
	return k, d, err
}
func (m *Monitor) sdCreateCase(c *gin.Context) {
	var in struct {
		Delivery, Zone, Operation, Impact, Expected string
		Version, Occurred, LastOK                   int64
		Evidence                                    *sdEvidenceInput
	}
	if !wbDecode(c, &in) {
		return
	}
	_, zoneErr := time.LoadLocation(in.Zone)
	now := time.Now().Unix()
	if in.Zone == "" || zoneErr != nil || in.Zone == "Local" || in.Occurred <= 0 || in.Occurred > now+60 || in.LastOK < 0 || in.LastOK > in.Occurred || !slices.Contains([]string{"lookup", "create", "generation", "delivery", "callback"}, in.Operation) || !sdSafeLabel(in.Impact) || !sdSafeLabel(in.Expected) {
		wbError(c, errWBInvalid)
		return
	}
	u := m.sdUser(c)
	// Replayed submissions from the same operator point to a single immutable case.
	id := wbDigest(m.cfg.SessionSecret, "sd-case-v1", u.Actor, u.Env, wbJSON(in))[:32]
	err := m.wbWrite(c.Request.Context(), func(tx *gorm.DB) error {
		d, err := m.sdGet(tx, u, in.Delivery, 0, "case")
		if err != nil {
			return err
		}
		if in.Version != d.Version {
			return errWBConflict
		}
		insert := tx.Exec("INSERT OR IGNORE INTO sd_case VALUES(?,?,?,?,?,?,?,?,?,?,?)", id, d.ID, d.Version, in.Occurred, in.Zone, in.LastOK, in.Operation, in.Impact, in.Expected, now, u.Actor)
		if insert.Error != nil || insert.RowsAffected == 0 {
			return insert.Error
		}
		if in.Evidence != nil {
			if in.Evidence.RunID != "" || in.Evidence.Version != d.Version || in.Evidence.Delivery != "" && in.Evidence.Delivery != d.ID {
				return errWBConflict
			}
			if err = m.sdSaveEvidence(tx, u, id, d, *in.Evidence); err != nil {
				return err
			}
		}
		return sdAudit(tx, u, d.Customer, "case", id, d.Version)
	})
	wbResult(c, gin.H{"id": id, "status": "open", "version": in.Version}, err)
}
func (m *Monitor) sdSaveEvidence(tx *gorm.DB, u sdUser, id string, d sdDelivery, in sdEvidenceInput) error {
	finding, err := sdDiagnose(in)
	if err != nil || in.Observed > time.Now().Unix()+60 {
		return errWBInvalid
	}
	trace := ""
	refs := []string{in.BusinessID, in.GatewayID, in.RequestID, in.TaskID}
	for _, r := range refs {
		if r != "" && (!sdTraceFormat.MatchString(r) || strings.HasPrefix(strings.ToLower(r), "sk-")) {
			return errWBInvalid
		}
	}
	eid := wbDigest(m.cfg.SessionSecret, "sd-evidence-v1", u.Actor, u.Env, id, wbJSON(in))[:32]
	if strings.Join(refs, "") != "" {
		trace, err = m.sdSeal(d, "trace:"+eid, wbJSON(refs))
		if err != nil {
			return err
		}
	}
	insert := tx.Exec("INSERT OR IGNORE INTO sd_evidence VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)", eid, id, d.Version, in.Source, in.Observed, in.Stage, in.HTTP, sdPublicCode(in.Code), finding, in.Identifier, trace, u.Actor, time.Now().Unix())
	if insert.Error != nil || insert.RowsAffected == 0 {
		return insert.Error
	}
	if in.RunID != "" {
		if err = tx.Exec("INSERT INTO sd_evidence_run(evidence,run) VALUES(?,?)", eid, in.RunID).Error; err != nil {
			return err
		}
	}
	return sdAudit(tx, u, d.Customer, "evidence", eid, d.Version)
}
func (m *Monitor) sdAddEvidence(c *gin.Context) {
	var in sdEvidenceInput
	if !wbDecode(c, &in) {
		return
	}
	u := m.sdUser(c)
	err := m.wbWrite(c.Request.Context(), func(tx *gorm.DB) error {
		k, d, err := m.sdCaseByID(tx, u, c.Param("id"), "case")
		if err != nil {
			return err
		}
		if in.Delivery != "" && in.Delivery != k.Delivery {
			return errWBConflict
		}
		if in.RunID != "" {
			run, target, e := m.sdRunByID(tx, u, in.RunID, "view")
			if e != nil {
				return e
			}
			if run.CaseID != k.ID || in.Delivery != k.Delivery || target.ID != k.Delivery || target.Customer != d.Customer || target.Version != in.Version || run.Version != in.Version || run.Seq == 0 || in.Observed < run.Created {
				return errWBConflict
			}
			if in.TaskID != "" {
				task, err := m.sdOpen(target, "task:"+run.ID, run.Task)
				if err != nil || task == "" || task != in.TaskID {
					return errWBConflict
				}
			}
			d = target
		} else if in.Version != k.Version {
			return errWBConflict
		}
		return m.sdSaveEvidence(tx, u, k.ID, d, in)
	})
	wbResult(c, gin.H{"status": "recorded"}, err)
}
func sdCaseEvidence(db *gorm.DB, id string) *gorm.DB {
	return db.Table("sd_evidence AS e").Select("e.*,link.run AS run_id").Joins("LEFT JOIN sd_evidence_run AS link ON link.evidence=e.id").Where("e.case_id=?", id).Order("e.observed DESC,e.created DESC,e.rowid DESC")
}
func (e *sdEvidence) AfterFind(*gorm.DB) error {
	if e.Stage == "callback" {
		_, e.Finding = sdCallback(e.HTTP, e.Code, e.Identifier, e.Finding)
	}
	return nil
}
func (m *Monitor) sdCaseDetail(c *gin.Context) {
	db := m.storeDB.WithContext(c.Request.Context())
	u := m.sdUser(c)
	k, d, err := m.sdCaseByID(db, u, c.Param("id"), "view")
	if err != nil {
		wbError(c, err)
		return
	}
	var ev []sdEvidence
	var runs []sdRun
	if err = sdCaseEvidence(db, k.ID).Limit(50).Find(&ev).Error; err == nil {
		err = db.Table("sd_run").Where("case_id=?", k.ID).Order("created DESC,rowid DESC").Limit(50).Find(&runs).Error
	}
	wbResult(c, gin.H{"case": k, "delivery": d, "evidence": ev, "runs": runs, "as_of": time.Now().Unix()}, err)
}
