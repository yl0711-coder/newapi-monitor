package monitor

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
)

type sdFakeTransport struct {
	calls atomic.Int64
	body  string
	code  int
}

func (f *sdFakeTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	f.calls.Add(1)
	if req.URL.Host != "ark.cn-beijing.volces.com" {
		panic("wrong target")
	}
	h := http.Header{}
	h.Set("Location", "https://example.invalid/private")
	return &http.Response{StatusCode: f.code, Header: h, Body: io.NopCloser(strings.NewReader(f.body))}, nil
}
func TestSeedanceArkSimulation(t *testing.T) {
	f := &sdFakeTransport{body: "{\"id\":\"abc\"}", code: 200}
	a := sdArk{client: sdArkClient(), key: wbID()}
	a.client.Transport = f
	d := sdDelivery{Protocol: "ark-v3", Model: "demo"}
	spec := sdSpec{Mode: "standard", Kind: "text", Scenario: "success", Duration: 4, Resolution: "480p", Payer: "support"}
	var p seedanceProvider = a
	if r := p.CreateOnce(t.Context(), d, spec, "abc"); r.Status != "accepted" {
		t.Fatal(r.Status)
	}
	f.code = 307
	if r := p.GetTask(t.Context(), d, "abc", ""); r.Status != "query_unknown" || f.calls.Load() != 2 {
		t.Fatal("redirect")
	}
	if r := p.ProbeArtifact(context.Background(), d, "abc"); r.Status != "unverified" {
		t.Fatal("artifact must be gated")
	}
}
