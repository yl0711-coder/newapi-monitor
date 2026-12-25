package monitor

import (
	"context"
	"encoding/json"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source"
	"net/http"
	"strings"
	"testing"
	"time"
)

type localDirectoryFixture struct{ value source.DirectorySnapshot }

func (d *localDirectoryFixture) Snapshot(_ context.Context, id int64) (source.DirectorySnapshot, error) {
	s := d.value
	s.ObservedAt = time.Now().Unix()
	return s, nil
}
func organizationHTTP(t *testing.T) (*referralHTTPFixture, *localDirectoryFixture, map[string]*http.Cookie, map[string]*http.Cookie) {
	t.Helper()
	caps := ident.Read | ident.Manage | ident.Approve
	f := referralHTTP(t, caps, caps)
	d := &localDirectoryFixture{source.DirectorySnapshot{DirectoryEpoch: "directory-e1", SiteID: "main", SourceEpoch: "e1", GroupID: 17, Name: "Synthetic Company", Members: []int64{1, 2}, ObservedAt: time.Now().Unix()}}
	if e := f.runtime.ConfigureDirectory(d); e != nil {
		t.Fatal(e)
	}
	return f, d, f.login(t, "one", nil), f.login(t, "two", nil)
}
func observeHTTP(t *testing.T, f *referralHTTPFixture, one map[string]*http.Cookie) (string, string) {
	t.Helper()
	path := "/api/referral/v1/agencies/" + strings.Repeat("b", 32) + "/organization-source/17"
	w := f.request("GET", path, "", one, nil)
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	v := jsonBody(t, w)
	if v["historical_membership_proven"] != false {
		t.Fatal(v)
	}
	b, e := json.Marshal(map[string]string{"expected_revision": "0", "expected_digest": v["digest"].(string), "evidence_ref": "directory-observation-proof", "reason": "observe not adopt history"})
	if e != nil {
		t.Fatal(e)
	}
	w = adminRequest(f, path, string(b), "observe", one, nil)
	if w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	id := jsonBody(t, w)["resource_id"].(string)
	w = f.request("GET", "/api/referral/v1/organization-versions/"+id, "", one, nil)
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	return jsonBody(t, w)["organization_id"].(string), id
}

func TestReferralOrganizationUsageDeepLink(t *testing.T) {
	f, _, one, _ := organizationHTTP(t)
	for _, tc := range []struct {
		query  string
		status int
	}{{"?group_id=17", 200}, {"?agency_id=" + strings.Repeat("b", 32), 200}, {"?group_id=17&agency_id=" + strings.Repeat("b", 32), 200}, {"?agency_id=" + strings.Repeat("b", 32) + "&agency_id=" + strings.Repeat("b", 32), 400}, {"?group_id=0", 400}, {"?group_id=017", 400}, {"?group_id=17&group_id=18", 400}, {"?group_id=17&agency_id=x", 400}, {"?", 400}} {
		w := f.request("GET", "/referral/organizations"+tc.query, "", one, nil)
		if w.Code != tc.status {
			t.Fatal(tc.query, w.Code, w.Body.String())
		}
	}
	w := f.request("GET", "/", "", one, nil)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `data-referral-enabled="true"`) || !strings.Contains(w.Body.String(), "MonitorAgency.groupCell(g.id)") {
		t.Fatal("usage organization entry not installed", w.Code)
	}
}
func TestReferralOrganizationHTTPBusinessChain(t *testing.T) {
	f, _, one, two := organizationHTTP(t)
	org, version := observeHTTP(t, f, one)
	agency := strings.Repeat("b", 32)
	overview := f.request("GET", "/api/referral/v1/agencies/"+agency+"/overview?month=2026-11", "", one, nil)
	if overview.Code != 200 || len(jsonBody(t, overview)["organizations"].([]any)) != 0 {
		t.Fatal("directory registration became agency assignment", overview.Code, overview.Body.String())
	}
	w := f.request("GET", "/api/referral/v1/agencies/"+agency+"/organizations?limit=25", "", one, nil)
	if w.Code != 200 || len(jsonBody(t, w)["items"].([]any)) != 1 {
		t.Fatal(w.Code, w.Body.String())
	}
	refs, e := json.Marshal(map[string]string{org: version})
	if e != nil {
		t.Fatal(e)
	}
	cases := []struct{ kind, org, agency, user, periods string }{
		{"assignment", org, "", "0", `[{"from":"2026-11-01","until":"2026-12-01","agency_id":"` + agency + `","agreement_ref":"signed-contract","renumber_ref":"explicit-renumber","renewal_ref":"explicit-renewal"}]`},
		{"membership", "", "", "1", `[{"from":"2026-11-01","until":"2026-12-01","organization_id":"` + org + `"}]`},
		{"override", org, agency, "0", `[{"from":"2026-11-01","until":"2026-11-16","method":"profit","rate_bps":"2500","policy_ref":"synthetic-policy","agreement_ref":"synthetic-exception"}]`},
	}
	for _, c := range cases {
		t.Run(c.kind, func(t *testing.T) {
			body, e := json.Marshal(map[string]string{"kind": c.kind, "organization_id": c.org, "agency_id": c.agency, "user_id": c.user, "expected_revision": "0", "directory_versions": string(refs), "intervals": c.periods, "evidence_ref": "explicit-period-evidence", "reason": "independently reviewed synthetic history"})
			if e != nil {
				t.Fatal(e)
			}
			w := adminRequest(f, "/api/referral/v1/timelines", string(body), "propose-"+c.kind, one, nil)
			if w.Code != 201 {
				t.Fatal(w.Code, w.Body.String())
			}
			id := jsonBody(t, w)["resource_id"].(string)
			path := "/api/referral/v1/term-revisions/" + id
			w = adminRequest(f, path+"/approve", `{"reason":"independent approval","evidence_ref":"approval-proof"}`, "approve-"+c.kind, two, nil)
			if w.Code != 201 {
				t.Fatal(w.Code, w.Body.String())
			}
			w = adminRequest(f, path+"/activate", `{"reason":"activate exact approved history"}`, "activate-"+c.kind, one, nil)
			if w.Code != 201 {
				t.Fatal(w.Code, w.Body.String())
			}
			q := "/api/referral/v1/timelines?kind=" + c.kind + "&organization_id=" + c.org + "&agency_id=" + c.agency + "&user_id=" + c.user
			w = f.request("GET", q, "", one, nil)
			if w.Code != 200 || jsonBody(t, w)["head_id"] != id {
				t.Fatal(w.Code, w.Body.String())
			}
			w = f.request("GET", path, "", one, nil)
			v := jsonBody(t, w)
			if w.Code != 200 || v["kind"] != c.kind || len(v["intervals"].([]any)) != 1 {
				t.Fatal(w.Code, w.Body.String())
			}
			replay := adminRequest(f, "/api/referral/v1/timelines", string(body), "propose-"+c.kind, one, nil)
			if replay.Code != 200 || jsonBody(t, replay)["replayed"] != true {
				t.Fatal(replay.Code, replay.Body.String())
			}
			if c.kind == "assignment" {
				w = f.request("GET", "/api/referral/v1/agencies/"+agency+"/overview?month=2026-11", "", one, nil)
				if w.Code != 200 {
					t.Fatal(w.Code, w.Body.String())
				}
				rows := jsonBody(t, w)["organizations"].([]any)
				if len(rows) != 1 || rows[0].(map[string]any)["group_id"] != "17" || rows[0].(map[string]any)["name"] != "Synthetic Company" {
					t.Fatal("activated association not visible", rows)
				}
			}
		})
	}
	if w := f.request("GET", "/referral/organizations", "", one, nil); w.Code != 200 || !strings.Contains(w.Body.String(), "组织关联与特约") {
		t.Fatal(w.Code, w.Body.String())
	}
}
func TestReferralOrganizationPreviewChangeAndStrictInput(t *testing.T) {
	f, d, one, _ := organizationHTTP(t)
	path := "/api/referral/v1/agencies/" + strings.Repeat("b", 32) + "/organization-source/17"
	w := f.request("GET", path, "", one, nil)
	digest := jsonBody(t, w)["digest"].(string)
	d.value.Name = "changed after preview"
	body, e := json.Marshal(map[string]string{"expected_revision": "0", "expected_digest": digest, "evidence_ref": "proof", "reason": "must re-preview"})
	if e != nil {
		t.Fatal(e)
	}
	w = adminRequest(f, path, string(body), "old-preview", one, nil)
	if w.Code != 409 {
		t.Fatal(w.Code, w.Body.String())
	}
	for _, raw := range []string{`null`, `{"bad":"bad"}`, `{"` + strings.Repeat("a", 32) + `":"` + strings.Repeat("b", 32) + `","` + strings.Repeat("a", 32) + `":"` + strings.Repeat("c", 32) + `"}`, `{} {}`, `{"` + strings.Repeat("a", 32) + `":42}`} {
		if _, e := directoryRefs(raw); e == nil {
			t.Fatal(raw)
		}
	}
	for _, q := range []string{"?kind=assignment", "?kind=assignment&organization_id=&agency_id=&user_id=0&extra=1", "?kind=membership&organization_id=&agency_id=&user_id=1&user_id=2"} {
		w = f.request("GET", "/api/referral/v1/timelines"+q, "", one, nil)
		if w.Code != 400 {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	d.value.SourceEpoch = "wrong-epoch"
	w = f.request("GET", path, "", one, nil)
	if w.Code != 503 {
		t.Fatal(w.Code, w.Body.String())
	}
}
