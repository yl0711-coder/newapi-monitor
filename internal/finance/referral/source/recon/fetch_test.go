//go:build linux || darwin

package recon

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// Only the test listener is dialled, even if an unrelated real tunnel exists.
func fixtureRecon(t *testing.T, responses map[string]Artifact) *http.Transport {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f, ok := responses[r.RequestURI]
		if !ok || r.Method != http.MethodGet || r.Host != "127.0.0.1:8095" ||
			r.Header.Get("Accept-Encoding") != "identity" || r.Header.Get("Cookie") != "" || r.Header.Get("Authorization") != "" {
			t.Error("unexpected request")
			w.WriteHeader(http.StatusForbidden)
			return
		}
		for key, vv := range f.Header {
			for _, v := range vv {
				w.Header().Add(key, v)
			}
		}
		_, _ = io.Copy(w, f.Body)
	}))
	t.Cleanup(srv.Close)
	return &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr != "127.0.0.1:8095" {
			return nil, ErrInvalid
		}
		return (&net.Dialer{}).DialContext(ctx, network, srv.Listener.Addr().String())
	}}
}

func TestFetchFixedReviewConsumption(t *testing.T) {
	a, _ := archiveFixture(t)
	p := permit()
	rows := basicRows()
	// Same customer, second account; refund already netted; unassigned and
	// same-name other customer must not become part of this customer's income.
	rows[2][1] = "客户甲"
	refund := basicRows()[0]
	refund[2], refund[6], refund[7] = "103", "-10.123456", "0.000000"
	orphan := basicRows()[0]
	orphan[0], orphan[2], orphan[6] = "", "104", "5.000001"
	data := factBytes(append(rows, refund, orphan)...)
	for n := 0; n < 2; n++ {
		f := fixedArtifact(&p, data)
		tr := fixtureRecon(t, map[string]Artifact{"/close.csv?m=2026-11&seq=2&detail=1": f})
		r, replay, err := a.fetch(t.Context(), p, tr)
		if err != nil || replay != (n == 1) || r.Status != "verified-not-imported" {
			t.Fatal(err, replay, r.Status)
		}
		v, err := a.ReviewMonth(t.Context(), p, r.ID)
		if err != nil || v.Sequence != 2 || v.Month != "2026-11" || v.SiteID != p.SiteID || v.SourceEpoch != p.SourceEpoch ||
			len(v.Customers) != 2 || v.Customers[0] != (CustomerReview{SourceID: "org-a", Name: "客户甲", Accounts: 2, Revenue: Revenue{219876544, 12000000, 3, 1}, CostReview: CostReview{AllocatedRows: 2, EstimatedRows: 1}}) ||
			v.Customers[1].SourceID != "org-b" || v.Customers[1].UsageMicro != 5000000 ||
			v.Unassigned != (Revenue{5000001, 0, 1, 0}) || v.Total != (Revenue{229876545, 12000000, 5, 1}) {
			t.Fatal(err, v)
		}
		wrong := p
		wrong.SourceEpoch = "replacement"
		if bad, err := a.ReviewMonth(t.Context(), wrong, r.ID); !errors.Is(err, ErrInvalid) || bad.ReceiptID != "" {
			t.Fatal("cross-scope receipt")
		}
	}
}

func TestReviewAmbiguousAndOverflow(t *testing.T) {
	a, _ := archiveFixture(t)
	p := permit()
	rows := basicRows()
	rows[1][1] = "客户甲新名"
	rows[2][2] = "101"
	f := fixedArtifact(&p, factBytes(rows...))
	r, _, err := a.Receive(t.Context(), p, f, nil)
	if err != nil {
		t.Fatal(err)
	}
	review, err := a.ReviewMonth(t.Context(), p, r.ID)
	if err != nil || len(review.Customers) != 2 || !review.Customers[0].Ambiguous ||
		review.Customers[0].Name != "" || !review.Customers[1].Ambiguous {
		t.Fatal("changed label or multiple customers not flagged", err)
	}
	rows = basicRows()
	rows[0][6], rows[0][7], rows[1][2] = "9223372036854.775807", "0.000000", "103"
	rows[3][2] = "103"
	f = fixedArtifact(&p, factBytes(rows...))
	r, _, err = a.Receive(t.Context(), p, f, nil)
	if err != nil {
		t.Fatal(err)
	}
	if v, err := a.ReviewMonth(t.Context(), p, r.ID); !errors.Is(err, ErrInvalid) || v.ReceiptID != "" {
		t.Fatal("overflow produced partial report")
	}
}

func TestFetchCurrentReviewSamePairOnly(t *testing.T) {
	a, dir := archiveFixture(t)
	p := permit()
	p.Month = "2026-12"
	data := factBytes(basicRows()...)
	doc := auditDocument(data)
	doc["month"], doc["computed_at"], doc["usage_final"] = "2026-12", int64(1798100000), false
	for _, mismatch := range []bool{true, false} {
		f, v := pair(&p, data, doc)
		v.Header.Set("X-Recon-Computed-At", "1798100000")
		if mismatch {
			f.Body = bytes.NewReader(append(data, '\n'))
		}
		tr := fixtureRecon(t, map[string]Artifact{"/audit.json?m=2026-12": v, "/export.csv?m=2026-12": f})
		r, replay, err := a.fetch(t.Context(), p, tr)
		if mismatch {
			if !errors.Is(err, ErrInvalid) || r.ID != "" || len(archiveEntries(t, dir)) != 1 {
				t.Fatal("mismatch accepted", err)
			}
			continue
		}
		if err != nil || replay || r.EvidenceSHA256 == "" {
			t.Fatal(err)
		}
		out, err := a.ReviewMonth(t.Context(), p, r.ID)
		if err != nil || out.ComputedAt != 1798100000 || out.Month != "2026-12" || out.Basis != "current-calculation" || out.Total.UsageMicro != 235000000 || out.Total.SubscriptionMicro != 12000000 {
			t.Fatal(err, out)
		}
	}
}

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestFetchRejectsIncompleteOrUnapproved(t *testing.T) {
	a, dir := archiveFixture(t)
	p := permit()
	p.FactsSHA256 = strings.Repeat("a", 64)
	calls := 0
	for _, code := range []int{200, 206, 302, 404, 429, 500} {
		tr := transportFunc(func(r *http.Request) (*http.Response, error) {
			calls++
			until, ok := r.Context().Deadline()
			if !ok || time.Until(until) > time.Minute {
				t.Fatal("missing deadline")
			}
			return &http.Response{StatusCode: code, ContentLength: 50, Header: http.Header{"Location": {"https://unused.invalid"}}, Body: io.NopCloser(strings.NewReader("short"))}, nil
		})
		if rec, _, err := a.fetch(t.Context(), p, tr); !errors.Is(err, ErrUnavailable) || rec.ID != "" {
			t.Fatal(code, err)
		}
	}
	if calls != 6 || len(archiveEntries(t, dir)) != 1 {
		t.Fatal("unexpected retry or publication")
	}
	tr := transportFunc(func(*http.Request) (*http.Response, error) {
		t.Fatal("unexpected outbound request")
		return nil, ErrInvalid
	})
	if _, _, err := a.fetch(t.Context(), permit(), tr); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := a.fetch(ctx, p, tr); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	a.admission <- struct{}{}
	_, _, err := a.fetch(t.Context(), p, tr)
	<-a.admission
	if !errors.Is(err, ErrArchiveBusy) {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := a.fetch(t.Context(), p, tr); !errors.Is(err, ErrArchiveClosed) {
		t.Fatal(err)
	}
}

// Only Recon's own answer means "not finalized". A wrong address, a proxy page
// or a Recon without this interface must be reported as a connection problem.
func TestOpenMonthIsNotConfusedWithWrongAddress(t *testing.T) {
	a, _ := archiveFixture(t)
	c, e := NewCloseClient(a, "http://recon:8095")
	if e != nil {
		t.Fatal(e)
	}
	for _, x := range []struct {
		media, body string
		open        bool
	}{
		{"text/plain; charset=utf-8", "未找到该月所请求的定稿\n", true},
		{"text/plain; charset=utf-8", "404 page not found\n", false},
		{"text/html", "<html>404</html>", false},
		{"", "", false},
	} {
		c.t = transportFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 404, ContentLength: -1, Header: http.Header{"Content-Type": {x.media}}, Body: io.NopCloser(strings.NewReader(x.body))}, nil
		})
		if _, _, e := c.Latest(t.Context(), "2026-11"); !errors.Is(e, ErrUnavailable) || errors.Is(e, ErrNoClose) != x.open {
			t.Fatal(x, e)
		}
	}
}
