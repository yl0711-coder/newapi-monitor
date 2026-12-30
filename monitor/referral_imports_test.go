package monitor

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
)

func importHTTP(t *testing.T, readOnly ...bool) *referralHTTPFixture {
	caps := ident.Read | ident.Prepare | ident.Manage | ident.Approve
	if len(readOnly) > 0 && readOnly[0] {
		caps = ident.Read
	}
	return importHTTPWithCaps(t, caps, ident.Read|ident.Approve)
}
func importHTTPWithCaps(t *testing.T, caps, second ident.Capability) *referralHTTPFixture {
	t.Helper()
	f := referralHTTP(t, caps, second)
	dir := filepath.Join(t.TempDir(), "originals")
	if e := os.Mkdir(dir, 0700); e != nil {
		t.Fatal(e)
	}
	a, e := recon.OpenArchive(dir)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = a.Close() })
	t.Cleanup(func() { _ = f.runtime.Close() })
	data := "customer_id,customer,user_id,sales_group,upstream,channel_id,revenue_cny,cost_cny,cost_kind,source,estimate_reason\n" +
		strings.Repeat("one,客户,101,private-group,private-upstream,1,1.000000,0.500000,agreed_allocation,usage,\n", 1001)
	h := sha256.Sum256([]byte(data))
	p := recon.Permit{SiteID: "main", SourceEpoch: "e1", NamespaceProof: "synthetic", Month: "2026-11", ProducerBuild: "fixture", ManifestSHA256: strings.Repeat("a", 64), Sequence: 2, FactsSHA256: hex.EncodeToString(h[:])}
	r, _, e := a.Receive(t.Context(), p, recon.Artifact{Body: bytes.NewBufferString(data), Header: http.Header{"Content-Type": {"text/csv"}, "X-Recon-Close-Seq": {"2"}, "X-Recon-Facts-Sha256": {p.FactsSHA256}}}, nil)
	if e != nil {
		t.Fatal(e)
	}
	e = f.runtime.ConfigureReconImports(a, []referral.ReconImportSource{{Ref: "approved-source", PersonID: "person-one", AgencyID: strings.Repeat("b", 32), ApprovalRef: "owner-approval-fixture", ReceiptID: r.ID, ValidUntil: time.Now().Add(time.Hour).Unix(), Permit: p}})
	if e != nil {
		t.Fatal(e)
	}
	return f
}
func importHeaders(cookies map[string]*http.Cookie, key string) func(*http.Request) {
	return func(r *http.Request) {
		r.Header.Set("Idempotency-Key", key)
		r.Header.Set("X-Referral-CSRF", cookies[referralCSRFCookie].Value)
	}
}
func TestReferralImportHTTPQueuedCompletedAndScoped(t *testing.T) {
	f := importHTTP(t)
	one := f.login(t, "one", nil)
	two := f.login(t, "two", nil)
	if w := f.request("GET", "/referral/imports", "", one, nil); w.Code != 200 || !strings.Contains(w.Body.String(), "import-source") {
		t.Fatal("management page", w.Code)
	}
	if w := f.request("GET", "/referral/imports.js", "", one, nil); w.Code != 200 || !strings.Contains(w.Body.String(), "/import-sources") {
		t.Fatal("management script", w.Code)
	}
	for i, cookies := range []map[string]*http.Cookie{one, two} {
		w := f.request("GET", "/api/referral/v1/import-sources", "", cookies, nil)
		if w.Code != 200 {
			t.Fatal(w.Code, w.Body.String())
		}
		visible := strings.Contains(w.Body.String(), "approved-source")
		if visible != (i == 0) {
			t.Fatal("catalog scope")
		}
		if visible && (!strings.Contains(w.Body.String(), `"agency_id":"`+strings.Repeat("b", 32)) || !strings.Contains(w.Body.String(), "synthetic agency") || !strings.Contains(w.Body.String(), "定稿第2版")) {
			t.Fatal("source scope/version not identifiable", w.Body.String())
		}
		for _, blocked := range []string{"private-upstream", "ReceiptID", "Permit", "ApprovalRef", "PersonID"} {
			if strings.Contains(w.Body.String(), blocked) {
				t.Fatal("internal catalog leaked")
			}
		}
	}
	body := `{"source_ref":"approved-source","reason":"synthetic authorized import"}`
	submit := func() map[string]any {
		w := f.request("POST", "/api/referral/v1/imports", body, one, importHeaders(one, "import-once"))
		if w.Code != 202 {
			t.Fatal(w.Code, w.Body.String())
		}
		out := map[string]any{}
		if e := json.Unmarshal(w.Body.Bytes(), &out); e != nil {
			t.Fatal(e)
		}
		return out
	}
	id := submit()["job_id"].(string)
	path := "/api/referral/v1/import-sources/approved-source/jobs/" + id
	until := time.Now().Add(6 * time.Second)
	for {
		w := f.request("GET", path, "", one, nil)
		if w.Code != 200 {
			t.Fatal(w.Code, w.Body.String())
		}
		if strings.Contains(w.Body.String(), "accepted") {
			break
		}
		if time.Now().After(until) {
			t.Fatal("import not completed", w.Body.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if submit()["job_id"] != id {
		t.Fatal("replay created job")
	}
	for _, blocked := range []struct {
		method, path, body string
		cookies            map[string]*http.Cookie
	}{
		{"GET", path, "", two},
		{"POST", "/api/referral/v1/imports", body, two},
		{"GET", path + "?path=/private", "", one},
		{"POST", "/api/referral/v1/imports", `{"source_ref":"approved-source","reason":"test","path":"/private"}`, one},
		{"POST", "/api/referral/v1/imports", `{"source_ref":"https://unexpected.invalid","reason":"test"}`, one},
	} {
		w := f.request(blocked.method, blocked.path, blocked.body, blocked.cookies, importHeaders(blocked.cookies, "blocked"))
		if w.Code < 400 {
			t.Fatal("unexpected acceptance", w.Code)
		}
	}
	f.authority.version.Store(8)
	if w := f.request("GET", path, "", one, nil); w.Code == 200 {
		t.Fatal("revoked credential sees job")
	}
}

func TestReferralImportReadOnlySourcesCannotSubmit(t *testing.T) {
	f := importHTTP(t, true)
	one := f.login(t, "one", nil)
	w := f.request("GET", "/api/referral/v1/import-sources", "", one, nil)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "\"can_import\":false") {
		t.Fatal(w.Code, w.Body.String())
	}
	w = f.request("POST", "/api/referral/v1/imports", `{"source_ref":"approved-source","reason":"not permitted"}`, one, importHeaders(one, "readonly"))
	if w.Code != 403 {
		t.Fatal("readonly write", w.Code)
	}
}
