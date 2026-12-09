// Package slssource pulls Hong Kong usage records from Aliyun SLS. It is the
// only package that links the SLS SDK, and only the AWS receiver imports it.
package slssource

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	sls "github.com/aliyun/aliyun-log-go-sdk"
	kitlog "github.com/go-kit/kit/log"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

// ErrSource marks a page that cannot be turned into envelopes as delivered.
var ErrSource = errors.New("unexpected SLS usage page")

// Client is the subset of the SLS SDK used here.
type Client interface {
	ListShards(project, logstore string) ([]*sls.Shard, error)
	GetCursor(project, logstore string, shardID int, from string) (string, error)
	PullLogs(project, logstore string, shardID int, cursor, endCursor string, logGroupMaxCount int) (*sls.LogGroupList, string, error)
}

func init() {
	// The SDK can dump whole HTTP requests, including the signed
	// Authorization header, to stdout. Keep it silent regardless of env.
	sls.GlobalDebugLevel = 0
	sls.Logger = kitlog.NewNopLogger()
}

// NewClient builds a client for one public SLS endpoint with short, bounded
// timeouts so a slow region cannot consume the whole Lambda run.
func NewClient(endpoint, accessKeyID, accessKeySecret string) (Client, error) {
	host, ok := strings.CutPrefix(endpoint, "https://")
	if !ok || !strings.HasSuffix(host, ".log.aliyuncs.com") || strings.ContainsAny(host, "/?#@") || accessKeyID == "" || accessKeySecret == "" {
		return nil, ErrSource
	}
	c := &sls.Client{
		Endpoint: endpoint, RequestTimeOut: 5 * time.Second, RetryTimeOut: 8 * time.Second,
		HTTPClient: &http.Client{Timeout: 6 * time.Second},
	}
	c.AccessKeyID, c.AccessKeySecret = accessKeyID, accessKeySecret //nolint:staticcheck // static AK from Secrets Manager, as the existing bridge uses
	return c, nil
}

// Source pulls exactly one log group per page. The Hong Kong collector writes
// at most 500 records per PutLogs call (one log group), so a page always fits
// one archive batch; a larger group is refused rather than split.
type Source struct{ client Client }

func New(client Client) (*Source, error) {
	if client == nil {
		return nil, ErrSource
	}
	return &Source{client: client}, nil
}

// Shards lists the shard IDs of the bound logstore.
func (s *Source) Shards(ctx context.Context, b siteusage.Binding) ([]int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !b.Valid() {
		return nil, ErrSource
	}
	shards, err := s.client.ListShards(b.Project, b.Logstore)
	if err != nil {
		return nil, err
	}
	ids := make([]int64, 0, len(shards))
	for _, sh := range shards {
		if sh == nil || sh.ShardID < 0 {
			return nil, ErrSource
		}
		ids = append(ids, int64(sh.ShardID))
	}
	return ids, nil
}

// CursorAt returns the SLS cursor for a delivery time, for explicit seeding
// and read-only probes. It never chooses a time by itself.
func (s *Source) CursorAt(ctx context.Context, b siteusage.Binding, unix int64) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if !b.Valid() || unix <= 0 {
		return "", ErrSource
	}
	return s.client.GetCursor(b.Project, b.Logstore, int(b.ShardID), strconv.FormatInt(unix, 10))
}

// PullPage returns the envelopes of the next log group. The SDK has no
// context support, so the context is checked before the call and the
// client's own timeouts bound the request.
func (s *Source) PullPage(ctx context.Context, b siteusage.Binding, cursor string, maxRecords int) (siteusage.Page, error) {
	if err := ctx.Err(); err != nil {
		return siteusage.Page{}, err
	}
	if !b.Valid() || cursor == "" || maxRecords <= 0 {
		return siteusage.Page{}, ErrSource
	}
	list, next, err := s.client.PullLogs(b.Project, b.Logstore, int(b.ShardID), cursor, "", 1)
	if err != nil {
		return siteusage.Page{}, err
	}
	if next == "" {
		return siteusage.Page{}, ErrSource
	}
	items, err := envelopes(list, maxRecords)
	if err != nil {
		return siteusage.Page{}, err
	}
	if next == cursor && len(items) > 0 {
		return siteusage.Page{}, ErrSource
	}
	return siteusage.Page{NextCursor: next, Records: items}, nil
}

// envelopes accepts only the collector's two content keys per log; any
// other key, a duplicate or a missing key fails the page.
func envelopes(list *sls.LogGroupList, maxRecords int) ([]siteusage.Envelope, error) {
	if list == nil {
		return nil, nil
	}
	var out []siteusage.Envelope
	for _, g := range list.LogGroups {
		if g == nil {
			return nil, ErrSource
		}
		for _, l := range g.Logs {
			if l == nil {
				return nil, ErrSource
			}
			var kind, body string
			var haveKind, haveBody bool
			for _, c := range l.Contents {
				if c == nil {
					return nil, ErrSource
				}
				switch c.GetKey() {
				case "record_kind":
					if haveKind {
						return nil, ErrSource
					}
					kind, haveKind = c.GetValue(), true
				case "usage_json":
					if haveBody {
						return nil, ErrSource
					}
					body, haveBody = c.GetValue(), true
				default:
					return nil, ErrSource
				}
			}
			if !haveKind || !haveBody {
				return nil, ErrSource
			}
			if len(out) == maxRecords {
				return nil, ErrSource
			}
			out = append(out, siteusage.Envelope{Kind: kind, Body: []byte(body)})
		}
	}
	return out, nil
}
