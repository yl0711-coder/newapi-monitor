package monitor

// Opt-in developer preview. It never runs Monitor.Start, reads environment
// settings, connects a source DB, or persists SQLite. Only the explicit small
// aggregate fixture is read; HTTP is read-only and bound to IPv4 loopback.
import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

type analysisPreviewMeta struct {
	SourceSet   string            `json:"source_set"`
	SourceSHA   map[string]string `json:"source_manifest_sha256"`
	DailyFrom   int64             `json:"daily_from"`
	MinuteFrom  int64             `json:"minute_from"`
	MinuteTo    int64             `json:"minute_to"`
	DefaultDate string            `json:"default_date"`
}

func newAnalysisPreviewMemoryStore(t *testing.T) *Monitor {
	t.Helper()
	m := &Monitor{cfg: Settings{LocalSnapshotOnly: true, LocalAuthBypass: true, AlertsDisabled: true,
		UsageFactsLocalReadOnly: true, UsageFactsReadEnabled: true, SessionSecret: randomSecret()}, chNames: map[string]string{}}
	if err := validateLocalAuthBypassSettings(m.cfg); err != nil {
		t.Fatal(err)
	}
	if err := m.openStore(":memory:"); err != nil {
		t.Fatal(err)
	}
	db, err := m.storeDB.DB()
	if err != nil {
		t.Fatal(err)
	}
	// :memory: belongs to a connection, not a pool. A second connection sees
	// an empty database and also lacks query_only. Pin this preview to the one
	// populated connection; do not alter any production/file-backed pool.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)
	db.SetConnMaxIdleTime(0)
	t.Cleanup(func() { _ = db.Close() })
	return m
}

func TestCustomerAnalysisPreviewConcurrentMetadata(t *testing.T) {
	m := newAnalysisPreviewMemoryStore(t)
	if err := m.storeDB.Create(&CustomerGroup{ID: 7, Name: "synthetic-company"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&TrackedUser{UserID: 42, Username: "synthetic-user", GroupID: 7}).Error; err != nil {
		t.Fatal(err)
	}
	db, _ := m.storeDB.DB()
	if err := m.storeDB.Exec("PRAGMA query_only=ON").Error; err != nil {
		t.Fatal(err)
	}
	// Occupy the original connection to deterministically force the condition
	// missed by serial HTTP checks. Metadata must queue, never open an empty DB.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	r := gin.New()
	r.GET("/usage/groups", m.listGroups)
	r.GET("/usage/users", m.listTrackedUsers)
	first := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest("GET", "/usage/groups", nil).WithContext(ctx))
		first <- w
	}()
	deadline := time.Now().Add(time.Second)
	for db.Stats().WaitCount == 0 && time.Now().Before(deadline) {
		select {
		case w := <-first:
			t.Fatalf("metadata did not wait for populated DB: HTTP %d %s", w.Code, w.Body.String())
		case <-time.After(time.Millisecond):
		}
	}
	if db.Stats().WaitCount == 0 {
		t.Fatal("metadata did not enter bounded pool queue")
	}
	_ = conn.Close()
	if w := <-first; w.Code != 200 || !strings.Contains(w.Body.String(), "synthetic-company") {
		t.Fatalf("first metadata: %d %s", w.Code, w.Body.String())
	}
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			path, expected := "/usage/groups", "synthetic-company"
			if i%2 == 1 {
				path, expected = "/usage/users", "synthetic-user"
			}
			w := httptest.NewRecorder()
			r.ServeHTTP(w, httptest.NewRequest("GET", path, nil).WithContext(ctx))
			if w.Code != 200 || !strings.Contains(w.Body.String(), expected) {
				t.Errorf("%s: %d %s", path, w.Code, w.Body.String())
			}
		}(i)
	}
	wg.Wait()
	if db.Stats().MaxOpenConnections != 1 {
		t.Fatal("private memory DB must have one permanent pooled connection")
	}
	if err = m.storeDB.Exec("INSERT INTO customer_groups(id,name) VALUES(8,'must-not-write')").Error; err == nil {
		t.Fatal("read-only preview allowed write")
	}
	// A cancelled pool wait must not erase the database or remove query_only.
	conn, err = db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	blocked, stop := context.WithCancel(ctx)
	stop()
	if err = m.storeDB.WithContext(blocked).Model(&CustomerGroup{}).Count(new(int64)).Error; err == nil {
		t.Fatal("cancelled read succeeded")
	}
	_ = conn.Close()
	var count int64
	if err = m.storeDB.Model(&CustomerGroup{}).Count(&count).Error; err != nil || count != 1 {
		t.Fatalf("cancel erased data: count=%d err=%v", count, err)
	}
	interrupted, interrupt := context.WithTimeout(context.Background(), time.Millisecond)
	defer interrupt()
	var sum int64
	err = m.storeDB.WithContext(interrupted).Raw("WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<1000000) SELECT SUM(x) FROM n").Scan(&sum).Error
	if err == nil {
		t.Fatal("long synthetic read did not respect cancellation")
	}
	if err = m.storeDB.Model(&CustomerGroup{}).Count(&count).Error; err != nil || count != 1 {
		t.Fatalf("interrupted SQL erased preview: %v", err)
	}
	if err = m.storeDB.Exec("INSERT INTO customer_groups(id,name) VALUES(9,'still-must-not-write')").Error; err == nil {
		t.Fatal("query_only lost after cancellation")
	}
}

func loadAnalysisPreview(t *testing.T, path string) *Monitor {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var envelope struct {
		SHA256 string `json:"sha256"`
		Bytes  int    `json:"uncompressed_bytes"`
		Gzip   string `json:"gzip_base64"`
	}
	if err = json.NewDecoder(io.LimitReader(f, 18<<20)).Decode(&envelope); err != nil {
		t.Fatal(err)
	}
	compressed, err := base64.StdEncoding.DecodeString(envelope.Gzip)
	if err != nil || len(compressed) > 12<<20 {
		t.Fatal("invalid compressed fixture")
	}
	z, err := gzip.NewReader(bytes.NewReader(compressed))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(io.LimitReader(z, (64<<20)+1))
	_ = z.Close()
	if err != nil || len(raw) > 64<<20 || len(raw) != envelope.Bytes {
		t.Fatal("fixture size mismatch")
	}
	h := sha256.Sum256(raw)
	if hex.EncodeToString(h[:]) != envelope.SHA256 {
		t.Fatal("fixture checksum mismatch")
	}
	var fixture struct {
		Meta   analysisPreviewMeta `json:"meta"`
		Tables map[string]struct {
			Columns []string `json:"columns"`
			Rows    [][]any  `json:"rows"`
		} `json:"tables"`
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if err = d.Decode(&fixture); err != nil {
		t.Fatal(err)
	}
	if fixture.Meta.DailyFrom <= 0 || fixture.Meta.MinuteTo <= fixture.Meta.MinuteFrom {
		t.Fatal("invalid fixture coverage")
	}
	m := newAnalysisPreviewMemoryStore(t)
	db, err := m.storeDB.DB()
	if err != nil {
		t.Fatal(err)
	}
	allowed := strings.Fields("tracked_users customer_groups usage_member_controls channel_snaps metric_finalize_states capacity_user_minute_samples metric_samples usage_daily_facts usage_hour_facts usage_fact_member_hour_states usage_fact_member_day_states usage_fact_published_members usage_fact_sync_states usage_fact_member_states usage_user_snapshots")
	if len(fixture.Tables) != len(allowed) {
		t.Fatal("fixture table mismatch")
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	identifier := regexp.MustCompile(`^[a-z][a-z0-9_]*$`)
	for _, name := range allowed {
		// Fresh in-memory schema can contain bootstrap singleton states. Replace
		// only these whitelisted runtime tables with the frozen source rows.
		if _, e := tx.Exec("DELETE FROM " + name); e != nil {
			t.Fatal(e)
		}
		data, ok := fixture.Tables[name]
		if !ok || len(data.Columns) == 0 {
			t.Fatalf("missing table %s", name)
		}
		cols := make([]string, len(data.Columns))
		marks := make([]string, len(cols))
		for i, col := range data.Columns {
			if !identifier.MatchString(col) {
				t.Fatal("invalid identifier")
			}
			cols[i] = `"` + col + `"`
			marks[i] = "?"
		}
		stmt, e := tx.Prepare("INSERT INTO " + name + " (" + strings.Join(cols, ",") + ") VALUES (" + strings.Join(marks, ",") + ")")
		if e != nil {
			t.Fatalf("prepare %s: %v", name, e)
		}
		for _, row := range data.Rows {
			if len(row) != len(cols) {
				t.Fatal("row shape mismatch")
			}
			for i, v := range row {
				if n, ok := v.(json.Number); ok {
					row[i], e = n.Int64()
					if e != nil {
						t.Fatal("noninteger fixture value")
					}
				}
			}
			if _, e = stmt.Exec(row...); e != nil {
				t.Fatalf("insert %s: %v", name, e)
			}
		}
		_ = stmt.Close()
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	fixture.Meta = loadAnalysisPreviewQualityWeek(t, m, fixture.Meta)
	// Narrow only this runtime copy. A subset must not certify absent history.
	if err = m.storeDB.Exec("UPDATE usage_fact_sync_states SET published_range_start=MAX(published_range_start,?)", fixture.Meta.DailyFrom).Error; err != nil {
		t.Fatal(err)
	}
	if err = m.storeDB.Exec("UPDATE metric_finalize_states SET coverage_from_ts=MAX(coverage_from_ts,?),next_ts=MIN(next_ts,?),ttft_coverage_from_ts=MAX(ttft_coverage_from_ts,?),ttft_coverage_through_ts=MIN(ttft_coverage_through_ts,?)", fixture.Meta.MinuteFrom, fixture.Meta.MinuteTo, fixture.Meta.MinuteFrom, fixture.Meta.MinuteTo).Error; err != nil {
		t.Fatal(err)
	}
	var state UsageFactSyncState
	if err = m.storeDB.First(&state, 1).Error; err != nil {
		t.Fatal(err)
	}
	m.setUsageFactsPublishedReadiness(true, state.PublishedRangeStart, state.PublishedThrough)
	m.publishUsageFactGenerations(state.Generation, state.ServingGeneration)
	m.usageCache = newUsageResultCacheForTest(nil, 128, 8<<20)
	t.Cleanup(m.usageCache.Close)
	if err = m.storeDB.Exec("PRAGMA query_only=ON").Error; err != nil {
		t.Fatal(err)
	}
	return m
}

func TestCustomerAnalysisLocalPreview(t *testing.T) {
	path := os.Getenv("NEXUS_CA_PREVIEW_FIXTURE")
	if path == "" {
		t.Skip("opt-in isolated local preview")
	}
	m := loadAnalysisPreview(t, path)
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())
	allowed := map[string]bool{"/me": true, "/usage/users": true, "/usage/groups": true, "/usage/matrix": true, "/usage/stats": true, "/usage/followups": true, "/usage/analysis": true, "/usage/analysis/overview": true, "/usage/analysis/details": true}
	r.Use(func(c *gin.Context) {
		host, _, e := net.SplitHostPort(c.Request.Host)
		if e != nil || host != "127.0.0.1" {
			c.AbortWithStatus(403)
			return
		}
		if c.Request.Method != "GET" && c.Request.Method != "HEAD" {
			c.AbortWithStatus(405)
			return
		}
		c.Header("Content-Security-Policy", "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'")
		if c.Request.URL.Path == "/" {
			injection := `<script>window.MONITOR_CUSTOMER_ANALYSIS_PREVIEW={date:"2026-11-25"};</script><div style="padding:10px 20px;background:#614820;color:#fff2cc;font:14px sans-serif">本机只读预览 · 11月26日13:40固定备份 · 分钟/质量样本仅11月25日 · 无后台同步 · 其他模块未开放</div>`
			if os.Getenv("NEXUS_CA_PREVIEW_QUALITY_DIR") != "" {
				injection = strings.Replace(injection, "11月26日13:40固定备份 · 分钟/质量样本仅11月25日", "逐日留存真实备份 · 质量覆盖11月19—25日七个完整日及18日15:00起 · 旧日与最新用量仍需逐范围对平", 1)
			}
			c.Header("Cache-Control", "no-store")
			page := pageHTML
			if i := strings.Index(page, "<body"); i >= 0 {
				if j := strings.Index(page[i:], ">"); j >= 0 {
					at := i + j + 1
					page = page[:at] + injection + page[at:]
				}
			}
			c.Data(200, "text/html; charset=utf-8", []byte(page))
			c.Abort()
			return
		}
		p := c.Request.URL.Path
		static := !strings.Contains(strings.TrimPrefix(p, "/"), "/") && (strings.HasSuffix(p, ".js") || strings.HasSuffix(p, ".css") || strings.HasSuffix(p, ".svg") || p == "/favicon.ico")
		if !allowed[p] && !static {
			c.AbortWithStatusJSON(503, gin.H{"error": "本机预览未开放此模块"})
			return
		}
		c.Next()
	})
	m.RegisterRoutes(r)
	port := os.Getenv("NEXUS_CA_PREVIEW_PORT")
	if port == "" {
		port = "0"
	}
	n, e := strconv.Atoi(port)
	if e != nil || n < 0 || n > 65535 {
		t.Fatal("invalid loopback preview port")
	}
	ln, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(n)))
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: r, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 20 * time.Second, IdleTimeout: 60 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 6*time.Hour)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()
	t.Logf("CUSTOMER_ANALYSIS_PREVIEW_URL=http://%s/#tab=usage PID=%d; read-only; lifetime 6h", ln.Addr(), os.Getpid())
	select {
	case <-ctx.Done():
	case err = <-done:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Fatal(err)
		}
	}
	shutdown, release := context.WithTimeout(context.Background(), 5*time.Second)
	defer release()
	if err = srv.Shutdown(shutdown); err != nil {
		t.Fatal(fmt.Errorf("preview shutdown: %w", err))
	}
}
