package monitor

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

func TestHKUsageReportUsesDollarsAndNamesItsSite(t *testing.T) {
	gin.SetMode(gin.TestMode)
	path := filepath.Join(t.TempDir(), "hk.db")
	now := time.Date(2026, 12, 10, 4, 30, 0, 0, time.UTC)
	call := func(serve func(*gin.Context, string, time.Time), query string) (int, map[string]any) {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodGet, "/?"+query, nil)
		serve(c, path, now)
		var body map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		return w.Code, body
	}
	if code, body := call(serveHKUsageReport, ""); code != http.StatusServiceUnavailable || strings.Contains(body["error"].(string), path) {
		t.Fatalf("missing store: %d %v", code, body)
	}
	db, store, err := openHKUsageWriter(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	bucket := &hkFakeBucket{objects: map[string][]byte{}}
	hkReceive(t, bucket, "a", "b", now.Add(-time.Hour).Unix(), 1, 2, 3)
	reader, _ := siteusage.NewArchiveReader(bucket, "example-bucket")
	if err := hkImportTurn(t.Context(), reader, store); err != nil {
		t.Fatal(err)
	}
	code, body := call(serveHKUsageReport, "from=2026-12-09&to=2026-12-10")
	sum := body["summary"].(map[string]any)
	if code != 200 || body["site"] != "aliyun-hk" || sum["quota"] != 24.0 || sum["cost_usd"] != 24.0/500000 || sum["tokens"] != 30.0 || len(body["days"].([]any)) != 2 {
		t.Fatalf("report %d %v", code, body)
	}
	for _, bad := range []string{"from=x", "user_id=0", "user_id=a", "from=2020-01-01&to=2026-12-10"} {
		if code, _ := call(serveHKUsageReport, bad); code != http.StatusBadRequest {
			t.Fatalf("%s: %d", bad, code)
		}
	}
	if code, _ := call(serveHKUsageStatus, ""); code != 200 {
		t.Fatalf("status %d", code)
	}
}

func TestHKSyncViewWarnsWhenDataStops(t *testing.T) {
	now := time.Unix(2_000_000, 0)
	at := func(d time.Duration) int64 { return now.Add(-d).Unix() }
	for want, st := range map[string]siteusage.SyncState{
		"ok":   {LastSuccessAt: at(time.Minute), NewestRecordAt: at(time.Hour)},
		"bad":  {LastSuccessAt: at(21 * time.Minute), NewestRecordAt: at(time.Hour)},
		"warn": {LastSuccessAt: at(time.Minute), NewestRecordAt: at(25 * time.Hour)},
	} {
		if v := hkSyncView(st, now); v.Level != want {
			t.Fatalf("want %s got %+v", want, v)
		}
	}
	failed := hkSyncView(siteusage.SyncState{LastSuccessAt: at(time.Minute), NewestRecordAt: at(time.Minute), LastError: "bucket secret-name"}, now)
	if failed.Level != "warn" || strings.Contains(failed.Message, "secret-name") {
		t.Fatalf("failed %+v", failed)
	}
	if v := hkSyncView(siteusage.SyncState{}, now); v.Level != "warn" {
		t.Fatalf("never synced %+v", v)
	}
}

func TestHKUsageSwitchAppearsOnlyWhenImportIsConfigured(t *testing.T) {
	if hkUsagePage(pageHTML, "") != pageHTML || strings.Contains(pageHTML, "siteSwitch") {
		t.Fatal("page changed without Hong Kong data")
	}
	page := hkUsagePage(pageHTML, "/data/hk.db")
	for _, part := range []string{`id="siteSwitch"`, `id="usageViewHK"`, `id="syncHKUsage"`, `src="/hk-usage.js`} {
		if strings.Count(page, part) != 1 {
			t.Fatalf("%s missing or repeated", part)
		}
	}
}
