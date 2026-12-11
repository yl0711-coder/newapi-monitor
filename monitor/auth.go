package monitor

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
)

// auth.go:登录鉴权与角色分权。复用 new-api 用户身份——账密提交给 new-api 验证,
// 取回角色后由监控签发自己的会话。不改 new-api 业务数据；RC26 鉴权成功后会
// 精确撤销本次临时登录会话，避免占用主站活跃会话名额。
//
// new-api 角色:1=普通用户 10=管理员 100=超级管理员(root)。
// 规则:仅 >=10 可登录;100 可改配置,10 仅看监控,<10 提示无权限。

const (
	roleAdmin = 10
	roleRoot  = 100
)

const sessionCookie = "newapi_monitor_session"
const sessionTTL = 12 * time.Hour

const (
	newAPIAuthUserAgent      = "NexusAPI-Monitor/auth"
	newAPIAuthRequestTimeout = 10 * time.Second
	newAPISessionRevokeLimit = 3 * time.Second
)

type newAPILoginResponse struct {
	Success bool   `json:"success"`
	Message string `json:"message"`
	Data    struct {
		Username    string `json:"username"`
		DisplayName string `json:"display_name"`
		Role        int    `json:"role"`
		AccessToken string `json:"access_token"`
		Session     struct {
			SID string `json:"sid"`
		} `json:"session"`
		User struct {
			Username    string `json:"username"`
			DisplayName string `json:"display_name"`
			Role        int    `json:"role"`
		} `json:"user"`
	} `json:"data"`
}

func randomSecret() string {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "insecure-default-change-me"
	}
	return hex.EncodeToString(b)
}

func newAPIAuthRequest(ctx context.Context, method, target string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, target, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", newAPIAuthUserAgent)
	return req, nil
}

// revokeTemporaryNewAPISession closes only the RC26 dashboard session created
// by the immediately preceding credential check. It deliberately uses the
// session-specific endpoint rather than revoke-others, so browser sessions and
// API keys cannot be affected.
func revokeTemporaryNewAPISession(cl *http.Client, base, accessToken, sid string) error {
	accessToken = strings.TrimSpace(accessToken)
	sid = strings.TrimSpace(sid)
	if accessToken == "" || sid == "" {
		return nil // RC4 and older login responses have no server-side session bundle.
	}

	ctx, cancel := context.WithTimeout(context.Background(), newAPISessionRevokeLimit)
	defer cancel()
	req, err := newAPIAuthRequest(ctx, http.MethodDelete, base+"/api/user/sessions/"+url.PathEscape(sid), nil)
	if err != nil {
		return errors.New("build temporary session revoke request failed")
	}
	req.Header.Set("Authorization", "Bearer "+accessToken)
	resp, err := cl.Do(req)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return fmt.Errorf("revoke temporary session timed out: %w", ctxErr)
		}
		// A net/http transport error normally embeds the full request URL. That
		// URL contains the session SID, so do not wrap or log the raw error.
		return errors.New("revoke temporary session request failed")
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("revoke temporary session: HTTP %d", resp.StatusCode)
	}
	return nil
}

// newapiAuth 用 new-api 账号密码验证身份,返回角色与显示名。
// ⚠️ 红线:账密只在内网转发给 new-api,绝不记录/打印。
func (m *Monitor) newapiAuth(username, password string) (role int, name string, err error) {
	base := strings.TrimRight(m.cfg.NewAPIBaseURL, "/")
	if base == "" {
		return 0, "", fmt.Errorf("未配置主站地址(MONITOR_NEWAPI_BASE_URL)")
	}
	jar, _ := cookiejar.New(nil)
	cl := &http.Client{Timeout: newAPIAuthRequestTimeout, Jar: jar}

	// 1) 登录(new-api 校验账密并下发会话 cookie)
	payload, _ := json.Marshal(map[string]string{"username": username, "password": password})
	req, err := newAPIAuthRequest(context.Background(), http.MethodPost, base+"/api/user/login", bytes.NewReader(payload))
	if err != nil {
		return 0, "", fmt.Errorf("构造主站登录请求失败: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := cl.Do(req)
	if err != nil {
		return 0, "", fmt.Errorf("连接主站失败: %w", err)
	}
	var lr newAPILoginResponse
	decodeErr := json.NewDecoder(resp.Body).Decode(&lr)
	resp.Body.Close()
	if decodeErr != nil {
		return 0, "", fmt.Errorf("解析主站登录响应失败: %w", decodeErr)
	}
	if !lr.Success {
		if lr.Message == "" {
			lr.Message = "用户名或密码错误"
		}
		return 0, "", fmt.Errorf("%s", lr.Message)
	}
	// RC26 creates a 30-day dashboard session for every successful login. The
	// monitor only needs the returned role, so close that exact session before
	// returning. Cleanup failure is observable but must not turn a valid login
	// into a retry loop that creates still more sessions.
	if lr.Data.AccessToken != "" && lr.Data.Session.SID != "" {
		defer func() {
			if cleanupErr := revokeTemporaryNewAPISession(cl, base, lr.Data.AccessToken, lr.Data.Session.SID); cleanupErr != nil {
				slog.Warn("NewAPI 临时登录会话回收失败", "err", cleanupErr)
			}
		}()
	}

	// RC4 将用户信息直接放在 data 下，RC26 改为 data.user，并在 data 中
	// 返回 access_token。两种结构都直接取登录响应中的角色，避免再打 /api/user/self。
	// /self 依赖会话 cookie:内网明文下 Secure cookie 不回发、经 CloudFront 时 Set-Cookie 可能被剥离,均会 401。
	loginRole := lr.Data.Role
	loginUsername := lr.Data.Username
	loginDisplayName := lr.Data.DisplayName
	if lr.Data.User.Role > 0 {
		loginRole = lr.Data.User.Role
		loginUsername = lr.Data.User.Username
		loginDisplayName = lr.Data.User.DisplayName
	}
	if loginRole > 0 {
		n := loginDisplayName
		if n == "" {
			n = loginUsername
		}
		if n == "" {
			n = username
		}
		return loginRole, n, nil
	}

	// 2) 兜底:登录响应未带角色时,再用会话取自身信息(含 role)
	req, err = newAPIAuthRequest(context.Background(), http.MethodGet, base+"/api/user/self", nil)
	if err != nil {
		return 0, "", fmt.Errorf("构造用户信息请求失败: %w", err)
	}
	if lr.Data.AccessToken != "" {
		req.Header.Set("Authorization", "Bearer "+lr.Data.AccessToken)
	}
	resp2, err := cl.Do(req)
	if err != nil {
		return 0, "", fmt.Errorf("获取用户信息失败: %w", err)
	}
	defer resp2.Body.Close()
	var sr struct {
		Success bool `json:"success"`
		Data    struct {
			Username    string `json:"username"`
			DisplayName string `json:"display_name"`
			Role        int    `json:"role"`
		} `json:"data"`
	}
	_ = json.NewDecoder(resp2.Body).Decode(&sr)
	if !sr.Success {
		return 0, "", fmt.Errorf("获取用户信息失败")
	}
	n := sr.Data.DisplayName
	if n == "" {
		n = sr.Data.Username
	}
	if n == "" {
		n = username
	}
	return sr.Data.Role, n, nil
}

// ---- 监控自己的会话(签名 cookie)----

// signSession 生成会话令牌:base64(payload).hex(hmac)。payload = name|role|issuedUnix。
func (m *Monitor) signSession(name string, role int, nowUnix int64) string {
	p := fmt.Sprintf("%s|%d|%d", strings.ReplaceAll(name, "|", "/"), role, nowUnix)
	enc := base64.RawURLEncoding.EncodeToString([]byte(p))
	mac := hmac.New(sha256.New, []byte(m.cfg.SessionSecret))
	mac.Write([]byte(enc))
	return enc + "." + hex.EncodeToString(mac.Sum(nil))
}

// verifySession 校验并解析会话,返回 name/role。
func (m *Monitor) verifySession(token string, nowUnix int64) (name string, role int, ok bool) {
	parts := strings.SplitN(token, ".", 2)
	if len(parts) != 2 {
		return "", 0, false
	}
	mac := hmac.New(sha256.New, []byte(m.cfg.SessionSecret))
	mac.Write([]byte(parts[0]))
	if !hmac.Equal([]byte(hex.EncodeToString(mac.Sum(nil))), []byte(parts[1])) {
		return "", 0, false
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return "", 0, false
	}
	f := strings.Split(string(raw), "|")
	if len(f) != 3 {
		return "", 0, false
	}
	role, _ = strconv.Atoi(f[1])
	issued, _ := strconv.ParseInt(f[2], 10, 64)
	if nowUnix-issued > int64(sessionTTL.Seconds()) {
		return "", 0, false // 过期
	}
	return f[0], role, true
}

func (m *Monitor) currentUser(c *gin.Context) (name string, role int, ok bool) {
	if m.cfg.LocalAuthBypass {
		return "本地快照", roleRoot, true
	}
	ck, err := c.Cookie(sessionCookie)
	if err != nil || ck == "" {
		return "", 0, false
	}
	return m.verifySession(ck, time.Now().Unix())
}

// requireRole 中间件:未登录→页面跳登录/接口 401;角色不足→403 无权限。
func (m *Monitor) requireRole(min int) gin.HandlerFunc {
	return func(c *gin.Context) {
		name, role, ok := m.currentUser(c)
		wantsJSON := authWantsJSON(c.Request)
		if !ok {
			if wantsJSON {
				c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "未登录", "login_required": true})
				return
			}
			c.Redirect(http.StatusFound, "/login")
			c.Abort()
			return
		}
		if role < min {
			if wantsJSON {
				c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": "无权限"})
				return
			}
			c.Data(http.StatusForbidden, "text/html; charset=utf-8", []byte(noPermHTML))
			c.Abort()
			return
		}
		c.Set("uname", name)
		c.Set("urole", role)
		c.Next()
	}
}

// authWantsJSON reports whether an unauthenticated/forbidden request must get
// a JSON 401/403 instead of a redirect to /login.
//
// Only a top-level page navigation should be redirected. A script request that
// follows the 302 receives the login page with 200, so a POST sent without an
// "Accept: application/json" header used to look successful while nothing had
// been saved (session expired). Write methods and browser fetch/XHR requests
// (Sec-Fetch-Dest: empty) therefore always get JSON.
func authWantsJSON(r *http.Request) bool {
	if strings.Contains(r.Header.Get("Accept"), "json") {
		return true
	}
	switch r.Method {
	case http.MethodGet, http.MethodHead:
	default:
		return true
	}
	return r.Header.Get("Sec-Fetch-Dest") == "empty"
}

// ---- 处理器 ----

func (m *Monitor) loginPage(c *gin.Context) {
	if _, _, ok := m.currentUser(c); ok {
		c.Redirect(http.StatusFound, "/")
		return
	}
	c.Data(http.StatusOK, "text/html; charset=utf-8", []byte(loginHTML))
}

func (m *Monitor) loginSubmit(c *gin.Context) {
	if !limitBodyForLogin(c) {
		return
	}
	var in struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	now := time.Now().Unix()
	// 管理端登录会转发到主站校验，按来源 IP 限制失败尝试，避免它成为
	// 对主站的凭证爆破/请求放大入口。ClientIP 仅在 Gin 配置的可信反代下读取 XFF。
	limKey := c.ClientIP()
	if m.adminLim != nil && m.adminLim.tooMany(limKey, now) {
		c.JSON(http.StatusTooManyRequests, gin.H{"error": "尝试次数过多，请稍后再试"})
		return
	}
	if err := c.ShouldBindJSON(&in); err != nil || in.Username == "" {
		if m.adminLim != nil {
			m.adminLim.fail(limKey, now)
		}
		c.JSON(http.StatusBadRequest, gin.H{"error": "请输入用户名和密码"})
		return
	}
	role, name, err := m.newapiAuth(in.Username, in.Password)
	if err != nil {
		if m.adminLim != nil {
			m.adminLim.fail(limKey, now)
		}
		c.JSON(http.StatusUnauthorized, gin.H{"error": err.Error()})
		return
	}
	if role < roleAdmin {
		if m.adminLim != nil {
			m.adminLim.fail(limKey, now)
		}
		c.JSON(http.StatusForbidden, gin.H{"error": "该账号无权限访问监控(需管理员及以上)"})
		return
	}
	tok := m.signSession(name, role, now)
	secure := c.Request.TLS != nil || c.GetHeader("X-Forwarded-Proto") == "https"
	c.SetSameSite(http.SameSiteLaxMode) // 会话 cookie 不随跨站请求发送:掐掉表单型 CSRF(监控只有站内导航,Lax 无副作用)
	c.SetCookie(sessionCookie, tok, int(sessionTTL.Seconds()), "/", "", secure, true)
	c.JSON(http.StatusOK, gin.H{"ok": true, "name": name, "role": role})
}

func logout(c *gin.Context) {
	c.SetCookie(sessionCookie, "", -1, "/", "", false, true)
	if strings.Contains(c.GetHeader("Accept"), "json") {
		c.JSON(http.StatusOK, gin.H{"ok": true})
		return
	}
	c.Redirect(http.StatusFound, "/login")
}

// serveMe 返回当前登录者(页面据此显示用户名、决定是否显示「报警设置」入口)，
// 并附带页面入口开关（只含布尔值，不含配置细节）。经营核算报表关闭时，
// 页面隐藏该入口并把内部账号配置放到渠道管理页。
func (m *Monitor) serveMe(c *gin.Context) {
	name := c.GetString("uname")
	role := c.GetInt("urole")
	c.JSON(http.StatusOK, gin.H{"name": name, "role": role, "is_root": role >= roleRoot,
		"features": gin.H{"finance_report": m.cfg.FinanceEnabled}})
}

const noPermHTML = `<!DOCTYPE html><html lang="zh-CN"><head><meta charset="UTF-8">
<title>无权限</title><style>body{background:#0f1117;color:#e2e8f0;font-family:-apple-system,sans-serif;
display:flex;align-items:center;justify-content:center;height:100vh;margin:0}
.box{text-align:center}h1{font-size:48px;margin:0}p{color:#94a3b8}a{color:#6366f1}</style></head>
<body><div class="box"><h1>🚫</h1><p>您的账号无权访问此页面</p><p><a href="/logout">退出登录</a></p></div></body></html>`
