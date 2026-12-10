package monitor

import (
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

func (m *Monitor) tokenMeterMarkers(c *gin.Context) {
	var q struct {
		From, To int64
		Channels []int64
		Models   []string
	}
	if !tokenMeterDecode(c, &q) {
		return
	}
	if q.From <= 0 || q.To <= q.From || q.To-q.From > 90*86400 || len(q.Channels)+len(q.Models) > 800 {
		c.JSON(400, gin.H{"error": "计量标记范围无效"})
		return
	}
	db, cancel, ok := m.tokenMeterReadDB(c)
	if !ok {
		return
	}
	defer cancel()
	base := db.Model(&TokenMeterFinding{}).Where("source_epoch=? AND current=1 AND risk=1 AND occurred_at>=? AND occurred_at<?", m.cfg.UsageFactsHistorySourceEpoch, q.From, q.To)
	channels := map[int64]int64{}
	models := map[string]int64{}
	if len(q.Channels) > 0 {
		var rows []struct{ ChannelID, N int64 }
		if err := base.Session(&gorm.Session{}).Select("channel_id, count(*) AS n").Where("channel_id IN ?", q.Channels).Group("channel_id").Scan(&rows).Error; err != nil {
			tokenMeterLocalError(c)
			return
		}
		for _, r := range rows {
			channels[r.ChannelID] = r.N
		}
	}
	if len(q.Models) > 0 {
		var rows []struct {
			Model string
			N     int64
		}
		if err := base.Session(&gorm.Session{}).Select("model, count(*) AS n").Where("model IN ?", q.Models).Group("model").Scan(&rows).Error; err != nil {
			tokenMeterLocalError(c)
			return
		}
		for _, r := range rows {
			models[r.Model] = r.N
		}
	}
	c.JSON(200, gin.H{"models": models, "channels": channels})
}
