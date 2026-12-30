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

func TestHKUsageLogsUseTheirOwnStoreAndRefuseUnknownFields(t *testing.T) {
	gin.SetMode(gin.TestMode)
	path := filepath.Join(t.TempDir(), "hk.db")
	m := &Monitor{hkUsageDB: path} // no main-site source at all
	r := gin.New()
	m.registerHKUsageLogRoutes(r.Group("/"))
	call := func(target string) (bool, string, map[string]any) {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/usage-logs/sites/hk/"+target, nil))
		var body struct {
			Success bool
			Message string
			Data    map[string]any
		}
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatalf("%s: %d %s", target, w.Code, w.Body)
		}
		return body.Success, body.Message, body.Data
	}
	if ok, msg, _ := call("list"); ok || strings.Contains(msg, path) {
		t.Fatalf("missing store: %v %q", ok, msg)
	}
	db, store, err := openHKUsageWriter(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	bucket := &hkFakeBucket{objects: map[string][]byte{}}
	hkReceive(t, bucket, "a", "b", time.Now().Add(-time.Hour).Unix(), 1, 2, 3)
	reader, _ := siteusage.NewArchiveReader(bucket, "example-bucket")
	if err := hkImportTurn(t.Context(), reader, store); err != nil {
		t.Fatal(err)
	}
	ok, _, d := call("list?page_size=2")
	items := d["items"].([]any)
	first := items[0].(map[string]any)
	if !ok || len(items) != 2 || d["has_more"] != true || d["next_cursor"] == nil || !strings.HasPrefix(first["username"].(string), "用户 #") {
		t.Fatalf("list %v", d)
	}
	if ok, _, d = call("list?type=5"); !ok || len(d["items"].([]any)) != 0 || d["total"] != 0.0 {
		t.Fatalf("errors are not exported: %v", d)
	}
	if ok, _, d = call("count"); !ok || d["total"] != 3.0 {
		t.Fatalf("count %v", d)
	}
	if ok, _, d = call("stat"); !ok || d["quota"] != 24.0 || d["rpm"] != nil || d["sync"] == nil {
		t.Fatalf("stat %v", d)
	}
	if ok, _, d = call("meta"); !ok || d["quota_display_type"] != "USD" {
		t.Fatalf("meta %v", d)
	}
	user := first["username"].(string)
	for _, q := range []string{user, strings.TrimPrefix(user, "用户 "), strings.TrimPrefix(user, "用户 #")} {
		if ok, _, d = call("count?username=" + strings.NewReplacer(" ", "%20", "#", "%23").Replace(q)); !ok || d["total"] == 0.0 {
			t.Fatalf("user %q: %v", q, d)
		}
	}
	for _, q := range []string{"username=alice", "username=0", "token_name=key", "diagnostic_scope=issues", "message=x", "upstream_request_id=x", "model_name=%25%25"} {
		if ok, msg, _ := call("list?" + q); ok || msg == "" {
			t.Fatalf("%s was silently ignored", q)
		}
	}
	if ok, _, _ := call("list?before_id=x&before_created_at=1"); ok {
		t.Fatal("bad cursor accepted")
	}
}
