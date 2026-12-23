package archiveio

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
)

func listing(key string) *s3.ListObjectsV2Output {
	return &s3.ListObjectsV2Output{IsTruncated: aws.Bool(false), Contents: []types.Object{{Key: aws.String(key), ETag: aws.String("tag"), Size: aws.Int64(32), LastModified: aws.Time(time.Unix(1700000000, 0))}}}
}
func TestListPageIsBoundedAndExplicit(t *testing.T) {
	for _, mode := range []string{"complete", "next", "empty", "foreign", "oversize", "zero_size", "duplicates", "too_many", "nil_size", "nil_time", "negative_size", "nil_output", "empty_token", "same_token", "extra_token", "sdk_error", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			_, key := golden(t)
			obj := listing(key)
			var err error
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			switch mode {
			case "next":
				obj.IsTruncated = aws.Bool(true)
				obj.NextContinuationToken = aws.String("next-token")
			case "empty":
				obj.Contents = nil
			case "foreign":
				obj.Contents[0].Key = aws.String(wirev1.NamespacePrefix + "unknown.json")
			case "oversize":
				obj.Contents[0].Size = aws.Int64(wirev1.MaxBatchBytes + 1)
			case "zero_size":
				obj.Contents[0].Size = aws.Int64(0)
			case "duplicates":
				obj.Contents = append(obj.Contents, obj.Contents[0])
			case "too_many":
				obj.Contents = make([]types.Object, 4)
			case "nil_size":
				obj.Contents[0].Size = nil
			case "nil_time":
				obj.Contents[0].LastModified = nil
			case "negative_size":
				obj.Contents[0].Size = aws.Int64(-1)
			case "nil_output":
				obj = nil
			case "empty_token":
				obj.IsTruncated = aws.Bool(true)
			case "same_token":
				obj.IsTruncated = aws.Bool(true)
				obj.NextContinuationToken = aws.String("old-token")
			case "extra_token":
				obj.NextContinuationToken = aws.String("unexpected")
			case "sdk_error":
				err = errors.New("private-key-data")
			}
			calls := 0
			client := stub{list: func(c context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
				calls++
				if aws.ToString(in.Bucket) != trust().Bucket || aws.ToString(in.Prefix) != wirev1.NamespacePrefix || aws.ToString(in.ContinuationToken) != "old-token" || aws.ToInt32(in.MaxKeys) != 3 || in.StartAfter != nil {
					t.Fatal("listing scope/budget changed")
				}
				if _, ok := c.Deadline(); !ok {
					t.Fatal("no deadline")
				}
				if mode == "cancel" {
					cancel()
				}
				return obj, err
			}}
			r, e := NewReader(client, trust(), time.Second)
			if e != nil {
				t.Fatal(e)
			}
			got, e := r.ListPage(ctx, "old-token", 3)
			good := mode == "complete" || mode == "next" || mode == "empty" || mode == "foreign" || mode == "oversize" || mode == "zero_size"
			if !good {
				if e == nil || len(got.Objects) != 0 || got.Next != "" || got.Complete || strings.Contains(e.Error(), "private") {
					t.Fatal("partial/secret returned", e)
				}
				return
			}
			if e != nil || calls != 1 {
				t.Fatal(e, calls)
			}
			if mode == "next" {
				if got.Complete || got.Next != "next-token" {
					t.Fatal(got)
				}
			} else if !got.Complete || got.Next != "" {
				t.Fatal(got)
			}
			if mode == "foreign" || mode == "oversize" || mode == "zero_size" {
				if len(got.Objects) != 1 || !got.Objects[0].Unexpected {
					t.Fatal("bad object silently skipped")
				}
			}
		})
	}
}
func TestInvalidListDoesNotStartNetwork(t *testing.T) {
	r, e := NewReader(stub{list: func(context.Context, *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
		t.Fatal("unexpected IO")
		return nil, nil
	}}, trust(), time.Second)
	if e != nil {
		t.Fatal(e)
	}
	for _, n := range []int32{0, -1, 501} {
		if _, e = r.ListPage(t.Context(), "", n); !errors.Is(e, ErrListing) {
			t.Fatal(e)
		}
	}
	if _, e = r.ListPage(t.Context(), strings.Repeat("a", 4097), 1); !errors.Is(e, ErrListing) {
		t.Fatal(e)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, e = r.ListPage(ctx, "", 1); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
}
func TestActualSDKOnePageRoundTrip(t *testing.T) {
	_, key := golden(t)
	calls := 0
	client := s3.NewFromConfig(aws.Config{Region: "us-west-2", Credentials: aws.AnonymousCredentials{}, RetryMaxAttempts: 1,
		HTTPClient: roundTrip(func(req *http.Request) (*http.Response, error) {
			calls++
			q := req.URL.Query()
			if req.Method != "GET" || req.URL.Path != "/synthetic-usage" || q.Get("list-type") != "2" || q.Get("prefix") != wirev1.NamespacePrefix || q.Get("max-keys") != "2" || q.Get("continuation-token") != "old-token" || q.Get("start-after") != "" {
				t.Fatal("SDK listing request")
			}
			xml := "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>next-token</NextContinuationToken><Contents><Key>" + key + "</Key><Size>32</Size><LastModified>2026-12-23T00:00:00Z</LastModified><ETag>tag</ETag></Contents></ListBucketResult>"
			return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/xml"}}, Body: io.NopCloser(strings.NewReader(xml)), Request: req}, nil
		})}, func(o *s3.Options) { o.BaseEndpoint = aws.String("https://synthetic.invalid"); o.UsePathStyle = true })
	r, e := NewReader(client, trust(), time.Second)
	if e != nil {
		t.Fatal(e)
	}
	p, e := r.ListPage(t.Context(), "old-token", 2)
	if e != nil || calls != 1 || p.Complete || p.Next != "next-token" || len(p.Objects) != 1 || p.Objects[0].Key != key || p.Objects[0].Unexpected {
		t.Fatal("SDK listing", p, e, calls)
	}
}
