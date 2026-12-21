package monitor

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestRetiredInfraRoutesAndECSLogBoundary(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	m := &Monitor{}
	m.RegisterRoutes(r)
	const path = "/sync/ecs-log-sources"
	found := false
	for _, route := range r.Routes() {
		if strings.HasPrefix(route.Path, "/infra") || strings.HasPrefix(route.Path, "/internal/host") {
			t.Errorf("retired route registered: %s %s", route.Method, route.Path)
		}
		if route.Path == path && route.Method == http.MethodGet {
			found = true
		}
	}
	if !found {
		t.Fatal("sync dashboard missing ECS log details")
	}
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Header.Set("Accept", "application/json")
	r.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("unexpected anonymous ECS log access status: %d", w.Code)
	}
	for _, fragment := range []string{`data-tab="server"`, `id="tab-server"`, "infra-assets.js", "capInfra", "capComponents"} {
		if strings.Contains(pageHTML, fragment) {
			t.Errorf("retired control still present: %s", fragment)
		}
	}
	if !strings.Contains(pageHTML, `id="ecsLogSources"`) || !strings.Contains(pageHTML, "MonitorECSLogSources?.load()") {
		t.Fatal("missing ECS log details on sync dashboard")
	}
}
