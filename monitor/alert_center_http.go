package monitor

import (
	"context"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
	"strconv"
	"time"
)

func (m *Monitor) registerAlertCenterRoutes(r *gin.Engine) {
	g := r.Group("/alert-center", noStoreSensitive, m.requireRole(roleAdmin), func(c *gin.Context) {
		if !m.cfg.AlertCenter.Enabled || c.Request.Method == "POST" && (m.cfg.LocalSnapshotOnly || m.cfg.LogChainOnDemandOnly) {
			wbError(c, errWBForbidden)
		}
	}, requestBodyLimit(16<<10), m.wbGuard("alert-center"))
	g.GET("/overview", m.acOverview)
	g.GET("/rules", m.acOverview)
	g.GET("/events", m.acEvents)
	g.GET("/events/:id", m.acDetail)
	root := g.Group("", m.requireRole(roleRoot))
	root.POST("/zones/:zone/save", m.acZoneSave)
	root.POST("/zones/:zone/preview", m.acZonePreview)
	root.POST("/zones/:zone/test", m.acZoneTest)
	root.POST("/rules/preview", m.acPreview)
	root.POST("/rules", m.acChangeRule)
	root.POST("/rules/:id/revisions", m.acChangeRule)
	root.POST("/rules/:id/silence", m.acSilence)
	root.GET("/receivers", m.acReceivers)
	root.POST("/receivers", m.acReceivers)
	root.GET("/deliveries", m.acDeliveries)
}
func (m *Monitor) acPreview(c *gin.Context) {
	var r acRule
	if !wbDecode(c, &r) {
		return
	}
	if r.Zone != "" {
		wbError(c, errWBInvalid)
		return
	}
	if err := validateRule(r); err != nil {
		wbError(c, err)
		return
	}
	ctx, stop := context.WithTimeout(c.Request.Context(), 2*time.Second)
	defer stop()
	if r.Notify {
		if _, err := acReceiverFor(m.storeDB.WithContext(ctx), m.cfg.AlertCenter.Environment, r.Receiver); err != nil {
			wbError(c, errWBInvalid)
			return
		}
	}
	b := m.evaluateRule(ctx, r, acCursor{}, time.Now(), &acInputs{}, true)
	hits, missing := 0, 0
	for _, f := range b.Facts {
		if f.Unknown {
			missing++
		} else if f.Hit {
			hits++
		}
	}
	reason := "试算不投递，不更新规则或冷却"
	if r.Kind == "token" {
		reason += "。按上一完整分钟至当前发布的候选试算，仅站内记录"
		if b.Status != "ok" {
			reason += "。未完整评估，命中数仅代表已读部分"
		}
		if len(b.Facts) > 100 {
			b.Facts = b.Facts[:100]
		}
	}
	c.JSON(200, gin.H{"batch": b, "hits": hits, "unknown": missing, "receiver": r.Receiver, "reason": reason})
}
func (m *Monitor) acChangeRule(c *gin.Context) {
	var in acRule
	if !wbDecode(c, &in) {
		return
	}
	if in.ID != c.Param("id") || in.Zone != "" || !acValidBinding(in) {
		wbError(c, errWBInvalid)
		return
	}
	var out acRule
	err := m.wbWrite(c.Request.Context(), func(tx *gorm.DB) error {
		var err error
		if err = acLegacyGuard(tx, m.cfg.AlertCenter.Environment, in.Kind); err != nil {
			return err
		}
		out, err = m.acSaveRule(tx, m.cfg.AlertCenter.Environment, c.GetString("uname"), in, time.Now().Unix(), m.cfg.UsageFactsHistorySourceEpoch)
		return err
	})
	if in.Kind == "token" && m.tokenMeterDB != nil && !m.tokenMeterMigrating.Load() && (err != nil || !in.Enabled) {
		// Re-read the committed rule set on its serialized writer. Concurrent
		// enables cannot lose their watch, even if the preceding save rolled back.
		if watchErr := m.wbWrite(c.Request.Context(), func(tx *gorm.DB) error {
			return acSyncWatch(tx, m.tokenMeterDB.WithContext(tx.Statement.Context))
		}); watchErr != nil && err == nil {
			err = watchErr
		}
	}
	wbResult(c, out, err)
}
func (m *Monitor) acSilence(c *gin.Context) {
	var in struct {
		From, To, Version int64
		Reason            string
	}
	if !wbDecode(c, &in) {
		return
	}
	if !sdSafeLabel(in.Reason) {
		wbError(c, errWBInvalid)
		return
	}
	env := m.cfg.AlertCenter.Environment
	var out acRule
	err := m.wbWrite(c.Request.Context(), func(tx *gorm.DB) error {
		r, err := acReadRule(tx, env, c.Param("id"))
		if err != nil {
			return err
		}
		if r.Zone != "" {
			return errWBForbidden
		}
		if err = acLegacyGuard(tx, env, r.Kind); err != nil {
			return err
		}
		if r.Version != in.Version {
			return errWBConflict
		}
		r.Reason = in.Reason
		r.SilentFrom = in.From
		r.SilentTo = in.To
		out, err = m.acSaveRule(tx, env, c.GetString("uname"), r, time.Now().Unix(), m.cfg.UsageFactsHistorySourceEpoch)
		return err
	})
	wbResult(c, out, err)
}
func (m *Monitor) acReceivers(c *gin.Context) {
	env := m.cfg.AlertCenter.Environment
	if c.Request.Method == "GET" {
		var rows []acReceiver
		err := m.storeDB.WithContext(c.Request.Context()).Table("ac_receiver_group").Select("id,name,version,active").Where("env=? AND id NOT LIKE 'zone:%'", env).Order("id").Limit(50).Find(&rows).Error
		wbResult(c, gin.H{"items": rows}, err)
		return
	}
	var rec acReceiver
	if !wbDecode(c, &rec) {
		return
	}
	if !sdLabel.MatchString(rec.Name) || rec.ID == "global" || acPrivate(rec.ID) || !acRecipients(rec.Recipients) {
		wbError(c, errWBInvalid)
		return
	}
	id := rec.ID
	if id == "" {
		id = wbID()
	}
	err := m.wbWrite(c.Request.Context(), func(tx *gorm.DB) error {
		if rec.ID == "" {
			var count int64
			if e := tx.Table("ac_receiver_group").Where("env=? AND id NOT LIKE 'zone:%'", env).Count(&count).Error; e != nil {
				return e
			}
			if count >= 50 {
				return errWBLimit
			}
			if rec.Version != 0 {
				return errWBConflict
			}
			if err := tx.Exec("INSERT INTO ac_receiver_group VALUES(?,?,?,1,?,?)", env, id, rec.Name, rec.Recipients, rec.Active).Error; err != nil {
				return err
			}
		} else if err := wbChanged(tx.Exec("UPDATE ac_receiver_group SET name=?,version=version+1,recipients=?,active=? WHERE env=? AND id=? AND version=?", rec.Name, rec.Recipients, rec.Active, env, id, rec.Version)); err != nil {
			return err
		}
		return acAudit(tx, env, c.GetString("uname"), "receiver", id, rec.Version+1, time.Now().Unix())
	})
	wbResult(c, gin.H{"id": id, "version": rec.Version + 1}, err)
}
func (m *Monitor) acOverview(c *gin.Context) {
	ctx, stop := context.WithTimeout(c.Request.Context(), 2*time.Second)
	defer stop()
	db := m.storeDB.WithContext(ctx)
	env := m.cfg.AlertCenter.Environment
	root := c.GetInt("urole") >= roleRoot
	var rules []acRule
	var zones []acZoneStatus
	err := db.Transaction(func(tx *gorm.DB) error {
		var readErr error
		rules, readErr = acListRules(tx, env, false)
		if readErr != nil {
			return readErr
		}
		zones, readErr = m.acZoneOverview(tx, rules, root)
		return readErr
	})
	if err != nil {
		wbError(c, err)
		return
	}
	if !root {
		for i := range rules {
			r := &rules[i]
			r.Receiver = ""
			r.Reason = ""
			r.Scope = ""
			r.Model = ""
			r.Channel = ""
			r.Category = ""
			r.Name = r.Kind
			r.BaselineEpoch = ""
			r.Baseline = 0
		}
	}
	var cursors []acCursor
	if err = db.Raw("SELECT s.* FROM ac_source_cursor s JOIN ac_rule r ON r.id=s.rule WHERE r.env=?", env).Scan(&cursors).Error; err != nil {
		wbError(c, err)
		return
	}
	for i := range cursors {
		cur := &cursors[i]
		if cur.Status != "ok" {
			continue
		}
		for _, r := range rules {
			if r.Kind != "token" || cur.Rule != r.ID {
				continue
			}
			if m.tokenMeterMigrating.Load() {
				cur.Status = "partial"
				continue
			}
			var tail struct {
				LegacyEnd, Seq int64
				Pending        bool
			}
			q := m.tokenMeterStore().WithContext(ctx).Raw("SELECT legacy_end,seq, EXISTS(SELECT 1 FROM ac_token_publication WHERE epoch=? AND seq>?) pending FROM ac_token_clock WHERE id=1", cur.Epoch, cur.Position).Scan(&tail)
			if q.Error != nil || q.RowsAffected != 1 || tail.Pending || cur.Position < tail.LegacyEnd || cur.Position > tail.Seq {
				cur.Status = "partial"
			}
		}
	}
	if !root {
		for i := range cursors {
			cursors[i].Epoch = ""
			cursors[i].Position = 0
		}
	}
	var activity []struct {
		Rule            string
		N, Hits, Latest int64
	}
	if err = db.Raw("SELECT rule,count(*) n,sum(hits) hits,max(latest) latest FROM ac_event WHERE env=? AND status='active' GROUP BY rule", env).Scan(&activity).Error; err != nil {
		wbError(c, err)
		return
	}
	var cfg struct {
		Enabled bool
		Ready   bool
	}
	if err = db.Model(&AlertConfig{}).Select("enabled, (smtp_host<>'' AND smtp_port>0) ready").Where("id=1").Scan(&cfg).Error; err != nil {
		wbError(c, err)
		return
	}
	c.JSON(200, gin.H{"root": root, "csrf": m.wbProof(c, "alert-center"), "env": env, "evaluate": m.acEvaluating(), "notify": m.acNotifyAllowed() && cfg.Enabled && cfg.Ready, "zones": zones, "rules": rules, "cursors": cursors, "activity": activity, "health": m.acHealth(ctx)})
}
func (m *Monitor) acHealth(ctx context.Context) gin.H {
	if !m.cfg.AlertCenter.Enabled {
		return nil
	}
	var h struct{ Pending, Oldest, Unknown, Failed, LastAccepted, LastEvaluation int64 }
	q := "SELECT count(*) FILTER(WHERE state='pending') pending,min(next_at) FILTER(WHERE state='pending') oldest,(SELECT count(*) FROM (SELECT 1 FROM ac_delivery WHERE env=? AND state='unknown' LIMIT 501)) unknown FROM ac_delivery WHERE env=? AND state='pending'"
	if err := m.storeDB.WithContext(ctx).Raw(q, m.cfg.AlertCenter.Environment, m.cfg.AlertCenter.Environment).Scan(&h).Error; err != nil {
		return gin.H{"status": "unavailable"}
	}
	db := m.storeDB.WithContext(ctx)
	env := m.cfg.AlertCenter.Environment
	if db.Raw("SELECT coalesce(max(s.attempt),0) FROM ac_source_cursor s JOIN ac_rule r ON r.id=s.rule WHERE r.env=? AND r.enabled=1", env).Scan(&h.LastEvaluation).Error != nil ||
		db.Raw("SELECT count(*) FROM (SELECT 1 FROM ac_delivery WHERE env=? AND state='failed' LIMIT 501)", env).Scan(&h.Failed).Error != nil ||
		db.Raw("SELECT coalesce(max(next_at),0) FROM ac_delivery WHERE env=? AND state='accepted'", env).Scan(&h.LastAccepted).Error != nil {
		return gin.H{"status": "unavailable"}
	}
	return gin.H{"evaluate": m.acEvaluating(), "queue": h, "writeFailures": m.acFailures.Load(), "lastWriteFailure": m.acFailedAt.Load()}
}
func (m *Monitor) acEvents(c *gin.Context) {
	n, t, id, ok := wbPage(c)
	if !ok {
		return
	}
	db := m.storeDB.WithContext(c.Request.Context())
	if c.Query("legacy") == "1" {
		var rows []struct {
			ID   string
			Ts   int64
			Kind string
		}
		if c.GetInt("urole") < roleRoot {
			wbError(c, errWBForbidden)
			return
		}
		v, _ := strconv.ParseInt(id, 10, 64)
		err := db.Model(&AlertLog{}).Select("cast(id as text) id,ts,kind").Where("(ts,id)<(?,?)", t, v).Order("ts DESC,id DESC").Limit(n).Scan(&rows).Error
		wbResult(c, gin.H{"legacy": rows}, err)
		return
	}
	root := c.GetInt("urole") >= roleRoot
	q := db.Table("ac_event").Where("env=? AND (latest,id)<(?,?)", m.cfg.AlertCenter.Environment, t, id)
	if zone := c.Query("zone"); zone != "" {
		kinds := acZoneKinds(zone)
		if len(kinds) == 0 {
			wbError(c, errWBInvalid)
			return
		}
		q = q.Where("kind IN ?", kinds)
	}
	for _, field := range []string{"kind", "status", "rule", "delivery"} {
		if v := c.Query(field); v != "" {
			q = q.Where(field+"=?", v)
		}
	}
	if root && c.Query("subject") != "" {
		q = q.Where("subject=?", c.Query("subject"))
	}
	if v := c.Query("from"); v != "" {
		q = q.Where("latest>=?", v)
	}
	if v := c.Query("to"); v != "" {
		q = q.Where("latest<?", v)
	}
	var rows []acEvent
	err := q.Order("latest DESC,id DESC").Limit(n).Find(&rows).Error
	if root {
		for i := range rows {
			rows[i].Evidence = acViewEvidence(rows[i].Evidence)
		}
	} else {
		for i := range rows {
			rows[i].Subject = "受限对象"
			rows[i].Evidence = "仅展示状态"
		}
	}
	wbResult(c, gin.H{"items": rows}, err)
}
func (m *Monitor) acDetail(c *gin.Context) {
	var e acEvent
	db := m.storeDB.WithContext(c.Request.Context())
	if err := db.Table("ac_event").Where("id=? AND env=?", c.Param("id"), m.cfg.AlertCenter.Environment).Take(&e).Error; err != nil {
		wbError(c, err)
		return
	}
	if c.GetInt("urole") < roleRoot {
		e.Subject = "受限对象"
		e.Evidence = "仅展示状态"
		c.JSON(200, gin.H{"event": e})
		return
	}
	var changes []struct {
		At, Through      int64
		Status, Evidence string
	}
	var deliveries []acDelivery
	var snapshot struct{ Body string }
	err := db.Table("ac_rule_revision").Where("rule=? AND version=?", e.Rule, e.Version).Take(&snapshot).Error
	if err == nil {
		err = db.Table("ac_event_change").Where("event=?", e.ID).Order("at DESC,id DESC").Limit(50).Find(&changes).Error
	}
	if err == nil {
		err = db.Table("ac_delivery").Omit("lease").Where("event=?", e.ID).Order("sequence DESC").Limit(50).Find(&deliveries).Error
	}
	e.Evidence = acViewEvidence(e.Evidence)
	for i := range changes {
		changes[i].Evidence = acViewEvidence(changes[i].Evidence)
	}
	wbResult(c, gin.H{"event": e, "changes": changes, "deliveries": deliveries, "rule": snapshot.Body}, err)
}
func (m *Monitor) acDeliveries(c *gin.Context) {
	var rows []acDelivery
	n, t, id, ok := wbPage(c)
	if !ok {
		return
	}
	err := m.storeDB.WithContext(c.Request.Context()).Table("ac_delivery").Omit("lease").Where("env=? AND (next_at,id)<(?,?)", m.cfg.AlertCenter.Environment, t, id).Order("next_at DESC,id DESC").Limit(n).Find(&rows).Error
	wbResult(c, gin.H{"items": rows}, err)
}
