package monitor

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

// Optional stdio bridge for headless UI tests. It has no listener, production
// configuration, source connection, sender or paid provider.
func TestWorkbenchBrowserBridge(t *testing.T) {
	if os.Getenv("MONITOR_TEST_WB_STDIO") != "1" {
		t.Skip("optional headless fixture")
	}
	m, r := wbFixture(t)
	var grants []sdGrant
	rvCheck(t, json.Unmarshal([]byte(m.cfg.Seedance.Grants), &grants))
	grants[1].Actor = "support"
	m.cfg.Seedance.Grants = wbJSON(grants)
	r.GET("/", m.servePage)
	for i := 1; i <= 2; i++ {
		chSeedCompany(t, m, fmt.Sprintf("fixture %d", i), int64(i))
	}
	r.GET("/customer-health/groups", m.requireRole(roleRoot), m.listCustomerHealthGroups)
	r.POST("/customer-health/groups/update", m.requireRole(roleRoot), m.updateCustomerHealthGroup)
	ck := m.signSession("support", roleRoot, time.Now().Unix())
	reader := bufio.NewScanner(os.Stdin)
	for reader.Scan() {
		var q struct{ Path, Method, Body, Proof string }
		if json.Unmarshal(reader.Bytes(), &q) != nil || !strings.HasPrefix(q.Path, "/") {
			t.Fatal("bad browser input")
		}
		if q.Path == "/__poll" {
			if !m.sdSimulation() || m.sdLive() {
				t.Fatal("only local simulation may advance")
			}
			for i := 1; i <= 3; i++ {
				m.sdPollDue(t.Context(), time.Now().Unix()+int64(i*60))
			}
			fmt.Println("WB-RESULT 200 e30=")
			continue
		}
		if q.Path == "/__verify" {
			var proofs []struct {
				Customer, Alias, CaseID, Delivery, Code, RunID string
				Version, HTTP                                  int64
			}
			rvCheck(t, m.storeDB.Raw("SELECT d.customer,d.alias,c.id case_id,d.id delivery,e.code,e.version,e.http,l.run run_id FROM sd_evidence e LEFT JOIN sd_evidence_run l ON l.evidence=e.id JOIN sd_case c ON c.id=e.case_id JOIN sd_delivery d ON d.id=c.delivery ORDER BY e.rowid").Scan(&proofs).Error)
			fmt.Printf("WB-RESULT 200 %s\n", base64.StdEncoding.EncodeToString([]byte(wbJSON(proofs))))
			continue
		}
		req := httptest.NewRequest(q.Method, "https://unit.invalid"+q.Path, bytes.NewBufferString(q.Body))
		req.AddCookie(&http.Cookie{Name: sessionCookie, Value: ck})
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json")
		req.Header.Set("Origin", "https://unit.invalid")
		req.Header.Set("X-Monitor-CSRF", q.Proof)
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		fmt.Printf("WB-RESULT %d %s\n", w.Code, base64.StdEncoding.EncodeToString(w.Body.Bytes()))
	}
	if err := reader.Err(); err != nil {
		t.Fatal(err)
	}
}
