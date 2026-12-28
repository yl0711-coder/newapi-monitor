package portal

import (
	"net/http"
	"strings"
	"testing"
)

func TestFormalPagePreservesAuthentication(t *testing.T) {
	{
		t.Run("default", func(t *testing.T) {
			auth := &fakeAuth{}
			h, err := NewWeb(auth, WebConfig{Origin: "https://finance.example"})
			if err != nil {
				t.Fatal(err)
			}
			root := webRequest(h, "GET", "/", "", nil)
			body := root.Body.String()
			if root.Code != 200 || !strings.Contains(body, "NexusAPI") || strings.Contains(body, "{{DATA_NOTICE}}") || strings.Contains(body, "<style") || strings.Contains(body, "onclick=") {
				t.Fatal("invalid monthly presentation")
			}
			for _, internal := range []string{"APIBridge", "演示", "合成联调", "非应付", "非正式应付", "来源归集", "完整水位", "尚未开放", "source-notice", "分成比例", "怎么算", "激活"} {
				if strings.Contains(body, internal) {
					t.Fatalf("internal copy exposed: %s", internal)
				}
			}
			for _, id := range []string{"state", "signed-out", "login", "signed-in", "business", "month", "show-earnings", "earnings-summary", "earnings-total", "earnings-total-note", "earnings-customer-count", "coverage", "customers", "more", "unavailable", "password", "logout"} {
				if strings.Count(body, `id="`+id+`"`) != 1 {
					t.Fatal("missing or duplicate functional element", id)
				}
			}
			if !strings.Contains(body, `data-earnings-only="true"`) || strings.Contains(body, `id="show-roster"`) || strings.Contains(body, `id="show-usage"`) || strings.Contains(body, `id="show-daily"`) {
				t.Fatal("monthly partner view did not become earnings-only")
			}
			css := webRequest(h, "GET", "/portal.css", "", nil)
			if css.Code != 200 || !strings.Contains(css.Body.String(), ".monthly-demo #show-daily{display:none!important}") || !strings.Contains(css.Body.String(), "@media(max-width:560px)") {
				t.Fatal("monthly responsive stylesheet not served")
			}
			if auth.calls != 0 {
				t.Fatal("static page read financial or authentication data")
			}
			// A presentation flag is not an alternate authentication mode.
			me := webRequest(h, "GET", Prefix+"/me", "", nil)
			if me.Code != http.StatusUnauthorized || auth.calls != 0 {
				t.Fatal("demo bypassed login")
			}
			login := webRequest(h, "POST", Prefix+"/auth/login", `{"login":"agent","password":"secret"}`, nil)
			if login.Code != 200 || auth.calls != 1 || strings.Contains(login.Body.String(), sampleToken) {
				t.Fatal("demo changed authentication boundary")
			}
			if denied := webRequest(h, "GET", "/", "", func(r *http.Request) { r.Host = "monitor.example" }); denied.Code != 403 {
				t.Fatal("demo accepted another host")
			}
		})
	}
}

// Earlier sections stay available only behind an explicit local flag. The
// formal site has no route to daily, roster or usage detail at all.
func TestFormalSiteHasNoDetailRoutes(t *testing.T) {
	h, auth := webFixture(t)
	for _, path := range []string{"/me/usage", "/me/daily", "/me/roster"} {
		if w := webRequest(h, "GET", Prefix+path+"?month=2026-11", "", func(r *http.Request) { r.AddCookie(&http.Cookie{Name: SessionCookie, Value: sampleToken}) }); w.Code != 404 || auth.calls != 0 {
			t.Fatal(path, w.Code)
		}
	}
	legacy, err := NewWeb(&fakeAuth{}, WebConfig{Origin: "https://finance.example", LegacySections: true})
	if err != nil {
		t.Fatal(err)
	}
	if webRequest(h, "GET", "/", "", nil).Body.String() != demoPage || webRequest(legacy, "GET", "/", "", nil).Body.String() != page || webRequest(legacy, "GET", "/portal.css", "", nil).Body.String() != stylesheet {
		t.Fatal("wrong page selected")
	}
}

// Partners see neutral wording only. Review states and their reasons belong to
// Monitor, never to this page.
func TestPartnerPageHasNoReviewWording(t *testing.T) {
	h, _ := webFixture(t)
	for _, path := range []string{"/", "/portal.js"} {
		body := webRequest(h, "GET", path, "", nil).Body.String()
		if body == "" {
			t.Fatal("nothing served", path)
		}
		for _, word := range []string{"定稿", "待确认", "待核对", "未确认", "预计", "暂估", "会变化", "为准", "未计入", "不平", "核查", "未获准", "已失效", "疑问", "有误", "异常", "待定", "暂不设置", "分配规则"} {
			if strings.Contains(body, word) {
				t.Errorf("%s shows partners %q", path, word)
			}
		}
	}
}
