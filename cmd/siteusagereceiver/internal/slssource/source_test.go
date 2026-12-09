package slssource

import (
	"errors"
	"testing"

	sls "github.com/aliyun/aliyun-log-go-sdk"
	"google.golang.org/protobuf/proto"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

type fakeClient struct {
	list      *sls.LogGroupList
	next      string
	err       error
	gotCount  int
	gotCursor string
}

func (f *fakeClient) ListShards(string, string) ([]*sls.Shard, error) {
	return []*sls.Shard{{ShardID: 0}, {ShardID: 1}}, nil
}

func (f *fakeClient) GetCursor(_, _ string, _ int, from string) (string, error) {
	return "at-" + from, nil
}

func (f *fakeClient) PullLogs(_, _ string, _ int, cursor, _ string, n int) (*sls.LogGroupList, string, error) {
	f.gotCursor, f.gotCount = cursor, n
	return f.list, f.next, f.err
}

func binding() siteusage.Binding {
	return siteusage.Binding{Site: siteusage.HongKongSite, Project: "example-hk-project", Logstore: "hk-usage"}
}

func logOf(kv ...string) *sls.Log {
	l := &sls.Log{Time: proto.Uint32(1)}
	for i := 0; i+1 < len(kv); i += 2 {
		l.Contents = append(l.Contents, &sls.LogContent{Key: proto.String(kv[i]), Value: proto.String(kv[i+1])})
	}
	return l
}

func group(logs ...*sls.Log) *sls.LogGroupList {
	return &sls.LogGroupList{LogGroups: []*sls.LogGroup{{Logs: logs}}}
}

func TestPullPageReturnsEnvelopesOneGroupAtATime(t *testing.T) {
	f := &fakeClient{list: group(logOf("record_kind", "usage", "usage_json", `{"a":1}`), logOf("usage_json", "{}", "record_kind", "smoke")), next: "c2"}
	s, _ := New(f)
	p, err := s.PullPage(t.Context(), binding(), "c1", siteusage.MaxBatchRecords)
	if err != nil || p.NextCursor != "c2" || len(p.Records) != 2 || f.gotCount != 1 || f.gotCursor != "c1" {
		t.Fatalf("unexpected page %+v %v count=%d", p, err, f.gotCount)
	}
	if p.Records[0].Kind != "usage" || string(p.Records[0].Body) != `{"a":1}` || p.Records[1].Kind != "smoke" {
		t.Fatalf("envelopes changed: %+v", p.Records)
	}
}

func TestPullPageRefusesUnexpectedShapes(t *testing.T) {
	cases := map[string]*fakeClient{
		"extra key":       {list: group(logOf("record_kind", "usage", "usage_json", "{}", "ip", "x")), next: "c2"},
		"duplicate key":   {list: group(logOf("record_kind", "usage", "record_kind", "smoke", "usage_json", "{}")), next: "c2"},
		"missing body":    {list: group(logOf("record_kind", "usage")), next: "c2"},
		"no next cursor":  {list: group(), next: ""},
		"stuck with data": {list: group(logOf("record_kind", "usage", "usage_json", "{}")), next: "c1"},
	}
	for name, f := range cases {
		s, _ := New(f)
		if _, err := s.PullPage(t.Context(), binding(), "c1", siteusage.MaxBatchRecords); !errors.Is(err, ErrSource) {
			t.Fatalf("%s: accepted (%v)", name, err)
		}
	}
	big := group(logOf("record_kind", "usage", "usage_json", "{}"), logOf("record_kind", "usage", "usage_json", "{}"))
	s, _ := New(&fakeClient{list: big, next: "c2"})
	if _, err := s.PullPage(t.Context(), binding(), "c1", 1); !errors.Is(err, ErrSource) {
		t.Fatal("oversized group split or accepted", err)
	}
}

func TestIdlePageAndHelpers(t *testing.T) {
	s, _ := New(&fakeClient{list: &sls.LogGroupList{}, next: "c1"})
	p, err := s.PullPage(t.Context(), binding(), "c1", siteusage.MaxBatchRecords)
	if err != nil || p.NextCursor != "c1" || len(p.Records) != 0 {
		t.Fatalf("idle page wrong: %+v %v", p, err)
	}
	ids, err := s.Shards(t.Context(), binding())
	if err != nil || len(ids) != 2 || ids[1] != 1 {
		t.Fatalf("shards: %v %v", ids, err)
	}
	if c, err := s.CursorAt(t.Context(), binding(), 1796803200); err != nil || c != "at-1796803200" {
		t.Fatalf("cursor: %q %v", c, err)
	}
	if _, err := s.CursorAt(t.Context(), binding(), 0); !errors.Is(err, ErrSource) {
		t.Fatal("zero time accepted", err)
	}
	wrong := binding()
	wrong.Logstore = "hk-newapi"
	if _, err := s.PullPage(t.Context(), wrong, "c1", 10); !errors.Is(err, ErrSource) {
		t.Fatal("runtime-log store pulled", err)
	}
}

func TestNewClientOnlyAcceptsSLSHTTPSEndpoints(t *testing.T) {
	for _, ep := range []string{"http://cn-hongkong.log.aliyuncs.com", "https://example.com", "https://x.log.aliyuncs.com/path", "https://a@x.log.aliyuncs.com"} {
		if _, err := NewClient(ep, "id", "secret"); !errors.Is(err, ErrSource) {
			t.Fatalf("%s accepted", ep)
		}
	}
	if _, err := NewClient("https://cn-hongkong.log.aliyuncs.com", "id", "secret"); err != nil {
		t.Fatal(err)
	}
	if _, err := NewClient("https://cn-hongkong.log.aliyuncs.com", "", "secret"); !errors.Is(err, ErrSource) {
		t.Fatal("empty key accepted")
	}
}
