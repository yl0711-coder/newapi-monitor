package monitor

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

type hkUsageRow struct {
	id, channel, quota int64
	group              string
}

func (b *hkFakeBucket) PutObject(_ context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	body, err := io.ReadAll(in.Body)
	b.objects[aws.ToString(in.Key)] = body
	return &s3.PutObjectOutput{}, err
}

// hkChannelStore writes a store through the real receive and import path.
func hkChannelStore(t *testing.T, at int64, list []siteusage.SiteChannel, usage []hkUsageRow) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "hk.db")
	db, store, err := openHKUsageWriter(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	bucket := &hkFakeBucket{objects: map[string][]byte{}}
	var items []siteusage.Envelope
	for _, u := range usage {
		body, _ := json.Marshal(map[string]any{"schema_version": 1, "record_kind": "usage", "site_id": siteusage.HongKongSite,
			"source_log_id": u.id, "created_at": at, "event_type": "consume", "user_id": 7, "token_id": 3, "channel_id": u.channel,
			"channel_name": "log-name", "group": u.group, "model": "m", "request_id": "r", "quota": u.quota, "prompt_tokens": 8,
			"completion_tokens": 2, "cache_read_tokens": nil, "cache_write_tokens": nil})
		items = append(items, siteusage.Envelope{Kind: "usage", Body: body})
	}
	batch, err := siteusage.Prepare(siteusage.Binding{Site: siteusage.HongKongSite, Project: "example-hk-project", Logstore: "hk-usage"}, "a", "b", items)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := siteusage.Receive(t.Context(), bucket, hkNoCursor{}, 0, batch); err != nil {
		t.Fatal(err)
	}
	if list != nil {
		sink, _ := siteusage.NewS3Archive(bucket, "example-bucket")
		if err := sink.PutChannels(t.Context(), siteusage.ChannelSnapshot{SchemaVersion: 1, Kind: siteusage.ChannelsKind,
			Site: siteusage.HongKongSite, CapturedAt: at, Channels: list}); err != nil {
			t.Fatal(err)
		}
	}
	reader, _ := siteusage.NewArchiveReader(bucket, "example-bucket")
	if err := hkImportTurn(t.Context(), reader, store); err != nil {
		t.Fatal(err)
	}
	return path
}

func hkReportFixture(from, to int64) *ChannelManagementReport {
	main := func(domain string, disabled bool) ChannelManagementDomain {
		return ChannelManagementDomain{Key: "domain:" + domain, Domain: domain, Configured: true, ManuallyDisabled: disabled,
			Usage:   ChannelUsageMetrics{Requests: 5, CostUSD: 9},
			Vendors: []ChannelManagementVendor{{Name: "v", Channels: []ChannelManagementChannel{{ID: 1, Name: "main-1"}}}}}
	}
	return &ChannelManagementReport{Meta: ChannelManagementMeta{FromTs: from, ToTs: to}, Summary: ChannelManagementSummary{Usage: ChannelUsageMetrics{Requests: 10}},
		Domains: []ChannelManagementDomain{main("shared.example", false), main("off.example", true), main("alone.example", false)}}
}

func TestHKChannelsJoinTheSharedUpstreamWithoutTouchingMainTotals(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	at := time.Now().Unix() - 60
	if err := m.storeDB.Create(&ChannelDomainAlias{Alias: "alias.example", Domain: "shared.example"}).Error; err != nil {
		t.Fatal(err)
	}
	m.hkUsageDB = hkChannelStore(t, at, []siteusage.SiteChannel{
		{ID: 1, Name: "hk-1", Status: 1, Host: "api.shared.example"}, {ID: 2, Name: "hk-2", Status: 2, Host: "alias.example"},
		{ID: 3, Name: "hk-3", Status: 3, Host: "off.example"}, {ID: 4, Name: "hk-4", Status: 2, Host: "new.example"}, {ID: 5, Name: "", Status: 1, Host: ""},
	}, []hkUsageRow{{1, 1, 500000, "g1"}, {2, 1, 250000, "g2"}, {3, 2, 500000, "g1"}, {4, 9, 1000000, ""}})
	report, before := hkReportFixture(at-3600, at+1), hkReportFixture(at-3600, at+1)
	m.addHKChannels(t.Context(), report, time.Now())
	if !report.HK.Available || report.HK.Message != "" || report.HK.Usage != (ChannelUsageMetrics{Requests: 4, Tokens: 40, CostUSD: 4.5}) {
		t.Fatalf("summary %+v", report.HK)
	}
	if !reflect.DeepEqual(report.Summary, before.Summary) || len(report.Domains) != 5 {
		t.Fatalf("main summary changed or wrong domains: %+v %d", report.Summary, len(report.Domains))
	}
	for i, d := range report.Domains[:3] {
		if !reflect.DeepEqual(d.Vendors, before.Domains[i].Vendors) || d.Usage != before.Domains[i].Usage {
			t.Fatalf("main-site part changed: %+v", d)
		}
	}
	shared := report.Domains[0].HKChannels
	if len(shared) != 2 || shared[0].Name != "hk-1" || len(shared[0].Groups) != 2 || shared[0].Usage.CostUSD != 1.5 || shared[1].Status != 2 || shared[1].Usage.CostUSD != 1 {
		t.Fatalf("shared %+v", shared)
	}
	if report.Domains[1].ManuallyDisabled || len(report.Domains[2].HKChannels) != 0 {
		t.Fatal("an upstream the Hong Kong site still uses must not read as disabled")
	}
	only, unknown := report.Domains[3], report.Domains[4]
	if only.Key != "hk:new.example" || !only.HKOnly || !only.ManuallyDisabled || only.Upstream.Configured {
		t.Fatalf("hk only %+v", only)
	}
	// Channel 5 has no address; channel 9 has usage but was never listed.
	if unknown.Key != hkUnmatchedKey || len(unknown.HKChannels) != 2 || unknown.HKChannels[1].Current || unknown.HKChannels[1].Usage.CostUSD != 2 {
		t.Fatalf("unmatched %+v", unknown)
	}
	var sum float64
	for _, d := range report.Domains {
		for _, ch := range d.HKChannels {
			sum += ch.Usage.CostUSD
		}
	}
	if sum != report.HK.Usage.CostUSD {
		t.Fatalf("channels add up to %v, total %v", sum, report.HK.Usage.CostUSD)
	}
	if active := m.hkActiveUpstreamDomains(t.Context()); !reflect.DeepEqual(active, map[string]bool{"shared.example": true, "off.example": true}) {
		t.Fatalf("active upstreams %v", active)
	}
}

func TestHKChannelsBeforeTheFirstListAndOnFailure(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	at := time.Now().Unix() - 60
	plain, _ := json.Marshal(hkReportFixture(at-3600, at+1))
	report := hkReportFixture(at-3600, at+1)
	m.addHKChannels(t.Context(), report, time.Now())
	if got, _ := json.Marshal(report); !bytes.Equal(got, plain) {
		t.Fatal("report changed although Hong Kong is not enabled")
	}
	m.hkUsageDB = filepath.Join(t.TempDir(), "missing.db")
	m.addHKChannels(t.Context(), report, time.Now())
	if report.HK == nil || report.HK.Available || report.HK.Message == "" || len(m.hkActiveUpstreamDomains(t.Context())) != 0 {
		t.Fatalf("unreadable store: %+v", report.HK)
	}
	report.HK = nil
	if got, _ := json.Marshal(report); !bytes.Equal(got, plain) {
		t.Fatal("main-site report changed by a Hong Kong failure")
	}
	m.hkUsageDB = hkChannelStore(t, at, nil, []hkUsageRow{{1, 4, 500000, "g"}})
	m.addHKChannels(t.Context(), report, time.Now())
	last := report.Domains[len(report.Domains)-1]
	if !report.HK.Available || report.HK.Message == "" || last.Key != hkUnmatchedKey || last.ManuallyDisabled ||
		last.HKChannels[0].Status != hkStatusUnknown || !last.HKChannels[0].Current || last.HKChannels[0].Name != "log-name" {
		t.Fatalf("before the first list: %+v %+v", report.HK, last)
	}
}
