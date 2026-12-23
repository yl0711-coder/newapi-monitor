package archiveio

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
)

type stub struct {
	get  func(context.Context, *s3.GetObjectInput) (*s3.GetObjectOutput, error)
	list func(context.Context, *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error)
}

func (s stub) GetObject(c context.Context, in *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	return s.get(c, in)
}
func (s stub) ListObjectsV2(c context.Context, in *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	return s.list(c, in)
}
func trust() wirev1.Trust {
	return wirev1.Trust{Scope: su.Scope{SiteID: su.HongKongSite, SourceEpoch: 1}, BindingID: "hk_first", Bucket: "synthetic-usage", Prefix: wirev1.NamespacePrefix, Binding: wirev1.Binding{Site: su.HongKongSite, Project: "example-hk-project", Logstore: "hk-usage"}}
}
func golden(t *testing.T) ([]byte, string) {
	t.Helper()
	data, e := os.ReadFile("../wirev1/testdata/legacy-v1.json")
	if e != nil {
		t.Fatal(e)
	}
	var g []struct {
		Body json.RawMessage
		Key  string
	}
	if e = json.Unmarshal(data, &g); e != nil || len(g) != 2 {
		t.Fatal(e)
	}
	return g[0].Body, g[0].Key
}

type closeBody struct {
	io.Reader
	closed bool
}

func (b *closeBody) Close() error { b.closed = true; return nil }
func output(body []byte) (*s3.GetObjectOutput, *closeBody) {
	b := &closeBody{Reader: bytes.NewReader(body)}
	sha := sha256.Sum256(body)
	return &s3.GetObjectOutput{Body: b, ContentLength: aws.Int64(int64(len(body))), ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(sha[:])), ChecksumType: types.ChecksumTypeFullObject, VersionId: aws.String("version-1"), ETag: aws.String("\"etag\"")}, b
}
func TestFetchVerifiesAndClosesEveryOutcome(t *testing.T) {
	for _, mode := range []string{"valid", "legacy_no_type", "sha", "missing_sha", "length", "oversize", "zero", "nil_length", "composite", "version", "etag", "read_error", "sdk_error", "cancel", "wrong_binding", "nil_body", "nil_output"} {
		t.Run(mode, func(t *testing.T) {
			body, key := golden(t)
			o, closer := output(body)
			var sdkErr error
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			switch mode {
			case "legacy_no_type":
				o.ChecksumType = ""
			case "sha":
				o.ChecksumSHA256 = aws.String(strings.Repeat("A", 44))
			case "missing_sha":
				o.ChecksumSHA256 = nil
			case "length":
				o.ContentLength = aws.Int64(int64(len(body) - 1))
			case "oversize":
				o.ContentLength = aws.Int64(wirev1.MaxBatchBytes + 1)
			case "zero":
				o.ContentLength = aws.Int64(0)
			case "nil_length":
				o.ContentLength = nil
			case "composite":
				o.ChecksumType = types.ChecksumTypeComposite
			case "version":
				o.VersionId = aws.String("wrong")
			case "etag":
				o.ETag = aws.String("wrong")
			case "read_error":
				closer.Reader = errorReader{}
			case "sdk_error":
				sdkErr = errors.New("synthetic-private-token")
			case "wrong_binding":
				body = []byte(strings.Replace(string(body), "example-hk-project", "another-hk-project", 1))
				o, closer = output(body)
			case "nil_body":
				o.Body = nil
			case "nil_output":
				o = nil
			}
			calls := 0
			client := stub{get: func(c context.Context, in *s3.GetObjectInput) (*s3.GetObjectOutput, error) {
				calls++
				if aws.ToString(in.Bucket) != trust().Bucket || aws.ToString(in.Key) != key || in.ChecksumMode != types.ChecksumModeEnabled || aws.ToString(in.IfMatch) != "\"etag\"" || aws.ToString(in.VersionId) != "version-1" {
					t.Fatal("lost pin")
				}
				if _, ok := c.Deadline(); !ok {
					t.Fatal("missing deadline")
				}
				if mode == "cancel" {
					cancel()
				}
				return o, sdkErr
			}}
			r, e := NewReader(client, trust(), time.Second)
			if e != nil {
				t.Fatal(e)
			}
			got, e := r.Fetch(ctx, ObjectRef{Key: key, VersionID: "version-1", ETag: "\"etag\""})
			if calls != 1 {
				t.Fatal(calls)
			}
			if mode == "valid" || mode == "legacy_no_type" {
				if e != nil || got.Size != int64(len(body)) || got.Archive.BatchID() == "" || got.VersionID != "version-1" {
					t.Fatal("valid object lost", e)
				}
			} else if e == nil || got.Archive.BatchID() != "" || strings.Contains(e.Error(), "private") {
				t.Fatal("bad object accepted or secret leaked")
			}
			if mode != "nil_output" && mode != "nil_body" && !closer.closed {
				t.Fatal("body leaked")
			}
		})
	}
}

type errorReader struct{}

func (errorReader) Read([]byte) (int, error) { return 0, errors.New("private-read-error") }

type endlessReader struct{ count int }

func (r *endlessReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = ' '
	}
	r.count += len(p)
	return len(p), nil
}
func TestOversizedResponseIsNotReadWithoutBound(t *testing.T) {
	_, key := golden(t)
	src := &endlessReader{}
	body := &closeBody{Reader: src}
	r, e := NewReader(stub{get: func(context.Context, *s3.GetObjectInput) (*s3.GetObjectOutput, error) {
		return &s3.GetObjectOutput{Body: body, ContentLength: aws.Int64(1)}, nil
	}}, trust(), time.Second)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = r.Fetch(t.Context(), ObjectRef{Key: key}); !errors.Is(e, ErrObject) {
		t.Fatal(e)
	}
	if src.count != wirev1.MaxBatchBytes+1 || !body.closed {
		t.Fatal("unbounded read or leaked body", src.count)
	}
}

func TestReaderRejectsBeforeIO(t *testing.T) {
	s := stub{get: func(context.Context, *s3.GetObjectInput) (*s3.GetObjectOutput, error) {
		t.Fatal("unexpected IO")
		return nil, nil
	}}
	for _, d := range []time.Duration{0, time.Microsecond, 31 * time.Second} {
		if _, e := NewReader(s, trust(), d); !errors.Is(e, ErrConfig) {
			t.Fatal(e)
		}
	}
	bad := trust()
	bad.Scope.SourceEpoch = 2
	if _, e := NewReader(s, bad, time.Second); !errors.Is(e, ErrConfig) {
		t.Fatal(e)
	}
	r, e := NewReader(s, trust(), time.Second)
	if e != nil {
		t.Fatal(e)
	}
	_, key := golden(t)
	for _, ref := range []ObjectRef{{Key: "foreign"}, {Key: key, VersionID: "a\nb"}, {Key: key, ETag: strings.Repeat("x", 1025)}} {
		if _, e = r.Fetch(t.Context(), ref); !errors.Is(e, ErrObject) {
			t.Fatal(e)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, e = r.Fetch(ctx, ObjectRef{Key: key}); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) Do(r *http.Request) (*http.Response, error) { return f(r) }
func TestActualSDKFullObjectAndConditionalRequest(t *testing.T) {
	body, key := golden(t)
	sha := sha256.Sum256(body)
	count := 0
	c := s3.NewFromConfig(aws.Config{Region: "us-west-2", Credentials: aws.AnonymousCredentials{}, RetryMaxAttempts: 1,
		HTTPClient: roundTrip(func(req *http.Request) (*http.Response, error) {
			count++
			if req.Method != "GET" || req.URL.Path != "/synthetic-usage/"+key || req.URL.Query().Get("versionId") != "version-1" || req.Header.Get("If-Match") != "\"etag\"" || req.Header.Get("X-Amz-Checksum-Mode") != "ENABLED" {
				t.Fatal("SDK request", req.Method, req.URL.Path)
			}
			header := http.Header{"X-Amz-Checksum-Sha256": []string{base64.StdEncoding.EncodeToString(sha[:])}, "X-Amz-Checksum-Type": []string{"FULL_OBJECT"}, "X-Amz-Version-Id": []string{"version-1"}, "Etag": []string{"\"etag\""}}
			header.Set("Content-Length", strconv.Itoa(len(body)))
			return &http.Response{StatusCode: 200, Header: header, Body: io.NopCloser(bytes.NewReader(body)), ContentLength: int64(len(body)), Request: req}, nil
		})}, func(o *s3.Options) { o.BaseEndpoint = aws.String("https://synthetic.invalid"); o.UsePathStyle = true })
	r, e := NewReader(c, trust(), time.Second)
	if e != nil {
		t.Fatal(e)
	}
	got, e := r.Fetch(t.Context(), ObjectRef{Key: key, VersionID: "version-1", ETag: "\"etag\""})
	if e != nil || got.Archive.BatchID() == "" || count != 1 {
		t.Fatal("SDK roundtrip failed", e, count)
	}
}
