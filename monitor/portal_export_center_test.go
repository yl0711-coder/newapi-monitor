package monitor

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/yl0711-coder/newapi-monitor/internal/exportcenter"
)

type exportMemory struct {
	mu sync.Mutex
	m  map[string][]byte
}

func (s *exportMemory) Put(_ context.Context, k string, r io.Reader) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[k] = b
	return nil
}

func (s *exportMemory) Get(_ context.Context, k string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if b, ok := s.m[k]; ok {
		return b, nil
	}
	return nil, errors.New("missing " + k)
}

func (s *exportMemory) Delete(_ context.Context, k string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.m, k)
	return nil
}

func (s *exportMemory) Link(_ context.Context, key, name string, _ time.Duration) (string, error) {
	return "https://files.example/" + key + "?name=" + name, nil
}

func exportDo(r *gin.Engine, ck *http.Cookie, method, path string) (int, map[string]any) {
	w := httptest.NewRecorder()
	req := httptest.NewRequest(method, path, nil)
	req.Host = "localhost"
	if method == http.MethodPost {
		req.Header.Set("Origin", "http://localhost")
		req.Header.Set("X-Usage-Bill-Request", "1")
	}
	req.AddCookie(ck)
	r.ServeHTTP(w, req)
	var out map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &out)
	return w.Code, out
}

func TestExportCenterIsOffByDefault(t *testing.T) {
	_, r, login := portalHKFixture(t)
	if w := portalDo(r, http.MethodGet, "/", "", login(1)); strings.Contains(w.Body.String(), "导出中心") {
		t.Fatal("the page must stay as it was")
	}
	if code, _ := exportDo(r, login(1), http.MethodGet, "/api/exports"); code != http.StatusNotFound {
		t.Fatal(code)
	}
	if _, ok := loadExportCenterConfig(func(k string) string { return map[string]string{"MONITOR_EXPORT_PG_DSN": "x"}[k] }, "r"); ok {
		t.Fatal("a half configuration must not enable it")
	}
}

func TestExportCenterEndToEnd(t *testing.T) {
	dsn := os.Getenv("EXPORT_TEST_PG")
	if dsn == "" {
		t.Skip("EXPORT_TEST_PG is not set")
	}
	db, err := pgxpool.New(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	if err := exportcenter.Migrate(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(t.Context(), "TRUNCATE export_tasks,export_chunks,river_job"); err != nil {
		t.Fatal(err)
	}
	m, spec, _ := exportSourceFixture(t)
	files := &exportMemory{m: map[string][]byte{}}
	if err := m.useExportCenter(context.Background(), db, files, files, exportcenter.Options{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.stopExportCenter(context.Background()) })
	r := gin.New()
	m.RegisterPortalRoutes(r)
	login := func(gid int64) *http.Cookie {
		return &http.Cookie{Name: portalSessionCookie, Value: m.signPortalSession(gid, 0, time.Now().Unix())}
	}
	if w := portalDo(r, http.MethodGet, "/", "", login(1)); !strings.Contains(w.Body.String(), "导出中心") {
		t.Fatal("no export center on the page")
	}
	day := func(ts int64) string { return time.Unix(ts, 0).In(usageCST).Format("2006-01-02") }
	q := "/api/exports?domain=all&from=" + day(spec.Start) + "&to=" + day(spec.Start+86400)
	if w := portalDo(r, http.MethodPost, q, "", login(1)); w.Code != http.StatusForbidden {
		t.Fatal("a request from another site must be refused", w.Code)
	}
	if code, out := exportDo(r, login(1), http.MethodPost, "/api/exports?domain=all&from=2099-01-01&to=2099-01-02"); code != http.StatusBadRequest {
		t.Fatal("days to come were accepted", code, out)
	}
	code, first := exportDo(r, login(1), http.MethodPost, q)
	_, second := exportDo(r, login(1), http.MethodPost, q)
	id := func(v map[string]any) string { s, _ := v["task"].(map[string]any)["id"].(string); return s }
	if code != http.StatusAccepted || id(first) == "" || id(first) != id(second) {
		t.Fatal(code, first, second)
	}
	path := "/api/exports/" + id(first)
	for end := time.Now().Add(time.Minute); ; time.Sleep(50 * time.Millisecond) {
		task, err := m.exportCenter().Get(t.Context(), 1, id(first))
		if err != nil || time.Now().After(end) || task.State == exportcenter.Failed {
			t.Fatal(err, task.State)
		}
		if task.State == exportcenter.Ready {
			break
		}
	}
	code, out := exportDo(r, login(1), http.MethodGet, path+"/download")
	if code != http.StatusOK || !strings.Contains(out["url"].(string), "/g1/"+id(first)+".csv") {
		t.Fatal(code, out)
	}
	rows := 0
	done, err := m.exportCenter().Get(t.Context(), 1, id(first))
	if err != nil || done.ObjectKey != "files/logs/"+done.CreatedAt.In(usageCST).Format("2006/01")+"/g1/"+done.ID+".csv" || !strings.Contains(done.Name, "-使用日志-"+portalExportSpan(spec.Start, spec.Start+2*86400)+".csv") {
		t.Fatal(err, done.ObjectKey, done.Name)
	}
	if kept := done.ExpiresAt.Sub(*done.FinishedAt); kept != 7*24*time.Hour {
		t.Fatal(kept)
	}
	b, _ := files.Get(t.Context(), done.ObjectKey)
	list, err := csv.NewReader(bytes.NewReader(b[3:])).ReadAll()
	if err != nil || bytes.Count(b, []byte("\xEF\xBB\xBF")) != 1 {
		t.Fatal(err)
	}
	rows += len(list) - 1
	for i := 2; i < len(list); i++ {
		if list[i][0] > list[i-1][0] || list[i][0] == list[0][0] {
			t.Fatal("not newest first, or a second header", i, list[i])
		}
	}
	if rows != 4671 { // two of three members, plus four records of the other domain
		t.Fatal(rows)
	}
	// Another customer can neither see, stop nor download it.
	if _, out := exportDo(r, login(2), http.MethodGet, "/api/exports"); len(out["tasks"].([]any)) != 0 {
		t.Fatal(out)
	}
	for _, x := range []string{http.MethodGet + " /download", http.MethodPost + " /cancel", http.MethodPost + " /remove"} {
		method, action, _ := strings.Cut(x, " ")
		if code, _ := exportDo(r, login(2), method, path+action); code != http.StatusNotFound {
			t.Fatal(x, code)
		}
	}
	// A member who left takes the right to the file along.
	if err := m.storeDB.Model(&TrackedUser{}).Where("user_id=32").Update("group_id", 2).Error; err != nil {
		t.Fatal(err)
	}
	if code, _ := exportDo(r, login(1), http.MethodGet, path+"/download"); code != http.StatusForbidden {
		t.Fatal(code)
	}
}
