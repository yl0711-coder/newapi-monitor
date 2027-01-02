package monitor

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"github.com/gin-gonic/gin"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func checkSeedanceOnceNetwork(t *testing.T) {
	for _, tc := range []struct {
		test string
		http int
		want string
	}{
		{"ok", 200, "running"}, {"redirect", 302, "query_unknown"}, {"forbidden", 403, "query_error"}, {"limited", 429, "limited"}, {"timeout", 0, "query_unknown"}, {"interrupted", 0, "query_unknown"}, {"wrong_id", 200, "query_unknown"},
	} {
		t.Run(tc.test, func(t *testing.T) {
			m, r := wbFixture(t)
			s := &m.cfg.Seedance
			s.Simulation = false
			s.Environment = "fixture"
			s.Ark = true
			var d sdDelivery
			wbCall(t, m, r, "/seedance/deliveries", sdDeliveryInput{Customer: "A", Alias: "isolated", Provider: "ark", Account: "test", Model: "sample", Project: "proj", Subject: "subject", Pool: "pool", ExternalRef: "r", Verified: true, Concurrency: 1, Key: wbID(), Identifier: "server"}, &d, 200)
			now := time.Now().Unix()
			var k struct{ ID string }
			wbCall(t, m, r, "/seedance/cases", gin.H{"Delivery": d.ID, "Version": 1, "Occurred": now, "Zone": "Asia/Shanghai", "Operation": "create", "Impact": "测试", "Expected": "完成"}, &k, 200)
			s.Contract = wbJSON([]sdContract{{Environment: s.Environment, Owner: "support", VerifyOnce: "item", Delivery: d.ID, Account: d.Account, Project: d.Project, Customer: d.Customer, Version: 1, Identifier: d.Identifier, KeyVersion: "1", Expires: now + 900, Model: d.Model, Tasks: map[string]sdTaskPermit{"item": {"task", k.ID, now + 800}}}})
			sdTestRoutes(t, m, d)

			sdTestAllow(t, m, r, d, "lookup", 0, false)
			calls := 0
			m.sdProvider = sdArk{client: &http.Client{Transport: sdWire(func(req *http.Request) (*http.Response, error) {
				calls++
				if req.URL.String() != sdArkPath+"/task" || req.Method != "GET" || !strings.HasPrefix(req.Header.Get("Authorization"), "Bearer ") {
					t.Fatal("unexpected request")
				}
				switch tc.test {
				case "timeout":
					return nil, context.DeadlineExceeded
				case "interrupted":
					return nil, io.ErrUnexpectedEOF
				case "wrong_id":
					return sdResponse(200, `{"id":"other","status":"succeeded"}`), nil
				case "redirect":
					res := sdResponse(302, "{}")
					res.Header.Set("Location", sdArkPath+"/other")
					return res, nil
				case "forbidden", "limited":
					return sdResponse(tc.http, `{"error":{"code":"AccessDenied"}}`), nil
				}
				return sdResponse(200, `{"id":"task","status":"running"}`), nil
			})}}
			path := "/seedance/cases/" + k.ID + "/lookup"
			in := gin.H{"External": "item", "Delivery": d.ID, "Version": 1}
			wbCall(t, m, r, path, in, nil, 403)
			in["VerifyOnce"] = true
			good := s.Egress
			for _, bad := range []string{strings.ReplaceAll(good, "direct", "relay"), strings.ReplaceAll(good, `"Route":`, `"Transport":"forward","Route":`)} {
				s.Egress = bad
				wbCall(t, m, r, path, in, nil, 403)
			}
			s.Egress = good
			var first, dup struct{ ID string }
			wbCall(t, m, r, path, in, &first, 202)
			wbCall(t, m, r, path, in, &dup, 202)
			m.sdPollDue(t.Context(), now+90)
			var run sdRun
			rvCheck(t, m.storeDB.Table("sd_run").Where("id=?", first.ID).Take(&run).Error)
			if first.ID != dup.ID || run.Mode != sdOnceMode || run.State != tc.want || run.NextPoll != 0 || run.Seq != 1 || calls != 1 {
				t.Fatalf("requests=%d state=%s seq=%d", calls, run.State, run.Seq)
			}
			wbCall(t, m, r, path, gin.H{"Run": first.ID, "Version": 1, "Seq": run.Seq}, nil, 403)
			fake := m.sdProvider
			m = verify17Restart(t, m)
			m.sdProvider = fake
			m.sdPollDue(t.Context(), now+120)
			var holds int64
			rvCheck(t, m.storeDB.Table("sd_budget_hold").Count(&holds).Error)
			if calls != 1 || holds != 0 {
				t.Fatal("unexpected resend or budget hold")
			}
		})
	}
}
func checkSeedanceDirectTLS(t *testing.T) {
	const host = "ark.cn-beijing.volces.com"
	for _, mode := range []string{"valid", "wrong-host", "unknown-root", "interrupted"} {
		t.Run(mode, func(t *testing.T) {
			pub, key, err := ed25519.GenerateKey(rand.Reader)
			rvCheck(t, err)
			name := host
			if mode == "wrong-host" {
				name = "wrong.example.invalid"
			}
			now := time.Now()
			leaf := &x509.Certificate{SerialNumber: big.NewInt(5), DNSNames: []string{name}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
			der, err := x509.CreateCertificate(rand.Reader, leaf, leaf, pub, key)
			rvCheck(t, err)
			cert, err := x509.ParseCertificate(der)
			rvCheck(t, err)
			pool := x509.NewCertPool()
			if mode != "unknown-root" {
				pool.AddCert(cert)
			}
			var calls, dials atomic.Int32
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Host != host || r.TLS.ServerName != host || r.Method != "GET" {
					t.Error("TLS endpoint changed")
				}
				_, _ = io.WriteString(w, `{"id":"task","status":"running"}`)
			}))
			srv.TLS = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}
			srv.StartTLS()
			defer srv.Close()
			c := sdArkClient()
			tr := c.Transport.(*http.Transport)
			if tr.Proxy != nil || !tr.DisableKeepAlives {
				t.Fatal("unexpected proxy or retry path")
			}
			tr.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
			tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
				dials.Add(1)
				if addr != host+":443" {
					t.Fatal("target changed")
				}
				if mode == "interrupted" {
					return nil, io.ErrUnexpectedEOF
				}
				return (&net.Dialer{}).DialContext(ctx, network, srv.Listener.Addr().String())
			}
			x := (sdArk{client: c, key: wbID()}).GetTask(t.Context(), sdDelivery{Protocol: "ark-v3"}, "task", "")
			if dials.Load() != 1 || mode == "valid" && (calls.Load() != 1 || x.Status != "running") || mode != "valid" && (calls.Load() != 0 || x.Status != "query_unknown") || mode != "interrupted" && mode != "valid" && x.Code != "TLSFailure" {
				t.Fatalf("dials=%d received=%d %s %s", dials.Load(), calls.Load(), x.Status, x.Code)
			}
		})
	}
}
