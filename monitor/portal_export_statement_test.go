package monitor

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/yl0711-coder/newapi-monitor/internal/exportcenter"
)

// Every bill type of the bill page gives the same file through the export
// center as through the direct download.
func TestExportCenterServesAllBillTypes(t *testing.T) {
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
	m, svc, bills, cookie, _ := periodTestService(t, simpleCST(2026, 11, 6, 12))
	files := &exportMemory{m: map[string][]byte{}}
	m.useExportStatements(svc)
	exportTestCustomers(m, mustGroup(t, m))
	if err := m.useExportCenter(context.Background(), db, files, files, exportcenter.Options{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.stopExportCenter(context.Background()) })
	r := gin.New()
	m.registerExportCenter(r)
	do := func(method, path string) (int, map[string]any) {
		return exportDo(r, cookie, method, "/api/exports"+path)
	}

	if code, out := do(http.MethodPost, "?period=day:2026-08-20"); code != http.StatusNotFound || !strings.Contains(out["error"].(string), "尚未生成") {
		t.Fatal(code, out)
	}
	var last exportcenter.Task
	for key, name := range map[string]string{"day:2026-08-20": "-日账单-20260820.xlsx", "week:2026-08-17": "-周账单-20260817-20260823.xlsx", "month:2026-08": "-月度账单-202608.xlsx",
		"quarter:2026-Q3": "-季度账单-2026Q3.xlsx"} {
		if w := periodCall(bills, cookie, "/generate", `{"period":"`+key+`"}`); w.Code != http.StatusAccepted && w.Code != http.StatusOK {
			t.Fatal(key, w.Code, w.Body)
		}
		periodRun(svc)
		issued, err := m.portalStatement(t.Context(), mustGroup(t, m), key)
		if err != nil {
			t.Fatal(key, err)
		}
		if code, _ := do(http.MethodPost, "?period="+url.QueryEscape(key)+"&publication=old"); code != http.StatusConflict {
			t.Fatal("an outdated page exported another version", code)
		}
		code, out := do(http.MethodPost, "?period="+url.QueryEscape(key)+"&publication="+issued.publication)
		if code != http.StatusAccepted {
			t.Fatal(key, code, out)
		}
		id, _ := out["task"].(map[string]any)["id"].(string)
		for end := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
			if last, err = m.exportCenter().Get(t.Context(), mustGroup(t, m), id); err != nil || time.Now().After(end) || last.State == exportcenter.Failed {
				t.Fatal(key, err, last)
			}
			if last.State == exportcenter.Ready {
				break
			}
		}
		if !strings.HasSuffix(last.Name, name) || last.Keep != 30*24*time.Hour || !strings.HasPrefix(last.ObjectKey, "files/b/") {
			t.Fatal(last)
		}
		got, _ := files.Get(t.Context(), last.ObjectKey)
		var want []byte
		if strings.HasPrefix(key, "month:") {
			want, err = issued.workbook()
			if err != nil {
				t.Fatal(err)
			}
		} else {
			req := httptest.NewRequest(http.MethodGet, "https://usage.example.invalid/api/period-bills/download?period="+url.QueryEscape(key)+"&publication="+issued.publication, nil)
			req.AddCookie(cookie)
			w := httptest.NewRecorder()
			bills.ServeHTTP(w, req)
			if want = w.Body.Bytes(); w.Code != http.StatusOK {
				t.Fatal(key, w.Code)
			}
		}
		if len(got) == 0 || periodWorkbookText(t, got) != periodWorkbookText(t, want) || !bytes.HasPrefix(got, []byte("PK")) {
			t.Fatal(key, "the exported file differs from the direct download")
		}
		if code, out := do(http.MethodGet, "/"+id+"/download"); code != http.StatusOK {
			t.Fatal(key, code, out)
		}
	}
	// A bill issued again makes the old file unavailable, with a reason.
	spec := portalExportSpec{Period: "day:2026-08-20", Publication: "old"}
	if _, err := m.portalStatementOf(t.Context(), last.GroupID, spec); !errors.Is(err, exportcenter.ErrRefused) || err.Error() != portalStatementChanged {
		t.Fatal(err)
	}
}

func mustGroup(t *testing.T, m *Monitor) int64 {
	t.Helper()
	var id int64
	if err := m.storeDB.Raw("SELECT id FROM customer_groups ORDER BY id LIMIT 1").Scan(&id).Error; err != nil || id == 0 {
		t.Fatal(id, err)
	}
	return id
}
