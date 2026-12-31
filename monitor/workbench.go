package monitor

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

// Independent opt-ins. Simulation has no network path and never spends money.
type SeedanceSettings struct {
	Ark, Probe                                                                    bool
	ExecutionRole, Egress                                                         string `json:"-"`
	Contract                                                                      string `json:"-"`
	Enabled, Query, Create, Simulation, BillingSync, Schedule, Acceptance, Notify bool
	Environment, Secret, KeyVersion, IdentifierSecret, Grants                     string
	Budget                                                                        int64
}
type AlertCenterSettings struct {
	RetentionDays                          int64
	Enabled, Evaluate, Notify, SingleOwner bool
	// TestNotify permits only the explicitly named acceptance environment to
	// send a manually requested test message. It never enables alert delivery.
	TestNotify     bool
	TestRecipients string
	Environment    string
}

func loadSeedanceSettings() SeedanceSettings {
	on := func(k string) bool { return env("MONITOR_SEEDANCE_"+k, "false") == "true" }
	return SeedanceSettings{ExecutionRole: env("MONITOR_SEEDANCE_EXECUTION_ROLE", ""), Egress: env("MONITOR_SEEDANCE_EGRESS", ""), Ark: on("ARK_ENABLED"), Probe: on("PROBE_ENABLED"), Contract: env("MONITOR_SEEDANCE_ARK_CONTRACT", ""), Enabled: on("ENABLED"), Query: on("QUERY_ENABLED"), Create: on("CREATE_ENABLED"), Simulation: on("SIMULATION"),
		BillingSync: on("BILLING_SYNC_ENABLED"), Schedule: on("SCHEDULE_ENABLED"), Acceptance: on("ACCEPTANCE_ENABLED"), Notify: on("NOTIFY_ENABLED"),
		Environment: env("MONITOR_SEEDANCE_ENV", "local"), Secret: env("MONITOR_SEEDANCE_SECRET", ""), KeyVersion: env("MONITOR_SEEDANCE_KEY_VERSION", "1"),
		IdentifierSecret: env("MONITOR_SEEDANCE_IDENTIFIER_SECRET", ""), Grants: env("MONITOR_SEEDANCE_GRANTS", ""), Budget: envInt64("MONITOR_SEEDANCE_SIMULATION_BUDGET", 0)}
}
func loadAlertCenterSettings() AlertCenterSettings {
	on := func(k string) bool { return env("MONITOR_ALERT_CENTER_"+k, "false") == "true" }
	return AlertCenterSettings{RetentionDays: envInt64("MONITOR_ALERT_CENTER_RETENTION_DAYS", 0), Enabled: on("ENABLED"), Evaluate: on("EVALUATE"), Notify: on("NOTIFY"), SingleOwner: on("SINGLE_OWNER"), TestNotify: on("TEST_NOTIFY"), TestRecipients: env("MONITOR_ALERT_CENTER_TEST_RECIPIENTS", ""), Environment: env("MONITOR_ALERT_CENTER_ENV", "local")}
}
func wbID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("random id unavailable")
	}
	return hex.EncodeToString(b[:])
}
func wbJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic("invalid internal snapshot")
	}
	return string(b)
}
func wbDigest(key string, v ...string) string {
	h := hmac.New(sha256.New, []byte(key))
	h.Write([]byte(wbJSON(v)))
	return hex.EncodeToString(h.Sum(nil))
}
func (m *Monitor) wbProof(c *gin.Context, purpose string) string {
	ck, err := c.Cookie(sessionCookie)
	if err != nil || ck == "" || m.cfg.SessionSecret == "" || m.cfg.LocalAuthBypass {
		return ""
	}
	return wbDigest(m.cfg.SessionSecret, purpose, ck, c.GetString("uname"))
}
func (m *Monitor) wbGuard(purpose string) gin.HandlerFunc {
	return func(c *gin.Context) {
		if c.Request.Method != http.MethodPost {
			return
		}
		u, err := url.Parse(c.GetHeader("Origin"))
		proof := m.wbProof(c, purpose)
		if proof == "" || err != nil || u.User != nil || !strings.EqualFold(u.Host, c.Request.Host) || (u.Scheme != "https" && (u.Scheme != "http" || c.Request.TLS != nil)) || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || !hmac.Equal([]byte(proof), []byte(c.GetHeader("X-Monitor-CSRF"))) {
			wbError(c, errWBForbidden)
			return
		}
		if c.ContentType() != "application/json" {
			wbError(c, errWBInvalid)
			return
		}
	}
}

var (
	errWBForbidden = errors.New("access_denied")
	errWBInvalid   = errors.New("invalid_input")
	errWBConflict  = errors.New("stale_version")
	errWBLimit     = errors.New("limit")
)

func wbError(c *gin.Context, err error) {
	code, msg, id := 503, "本地服务暂不可用", "unavailable"
	switch {
	case errors.Is(err, errSDNetwork):
		code, msg, id = 403, "Monitor 出口待核实或未获授权，未发送。请核对交付版本、执行角色、固定出口及上游回执。", "network_pending"
	case errors.Is(err, errWBForbidden):
		code, msg, id = 403, "没有操作权限或功能未开启", "forbidden"
	case errors.Is(err, gorm.ErrRecordNotFound):
		code, msg, id = 404, "记录不存在或不可见", "not_found"
	case errors.Is(err, errWBConflict):
		code, msg, id = 409, "记录已变更、确认过期或意图冲突，请重新加载", "conflict"
	case errors.Is(err, errWBInvalid):
		code, msg, id = 422, "请核对必填项、范围和参数", "invalid"
	case errors.Is(err, errWBLimit):
		code, msg, id = 429, "预算、容量或执行频率已达限制", "limit"
	}
	c.AbortWithStatusJSON(code, gin.H{"code": id, "error": msg, "stage": c.FullPath(), "retryable": code == 503, "id": wbID()})
}
func wbDecode(c *gin.Context, obj any) bool {
	dec := json.NewDecoder(c.Request.Body)
	dec.DisallowUnknownFields()
	if dec.Decode(obj) != nil || dec.Decode(&struct{}{}) != io.EOF {
		wbError(c, errWBInvalid)
		return false
	}
	return true
}
func wbResult(c *gin.Context, obj any, err error) {
	if err != nil {
		wbError(c, err)
		return
	}
	c.JSON(200, obj)
}
func wbChanged(res *gorm.DB) error {
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected != 1 {
		return errWBConflict
	}
	return nil
}
func (m *Monitor) wbWrite(ctx context.Context, fn func(*gorm.DB) error) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	return m.runLocalWrite(ctx, localWriteNormal, fn)
}
func wbMigrate(db *gorm.DB, stmts []string) error {
	return db.Transaction(func(tx *gorm.DB) error {
		for _, q := range stmts {
			if err := tx.Exec(q).Error; err != nil {
				return err
			}
		}
		return nil
	})
}
