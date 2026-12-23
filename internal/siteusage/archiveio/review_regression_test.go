package archiveio

import (
	"context"
	"errors"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type verificationContext struct {
	context.Context
	calls, failAt int
	failure       error
}

func (c *verificationContext) Err() error {
	c.calls++
	if c.calls >= c.failAt {
		return c.failure
	}
	return nil
}

func TestVerificationCancellationNeverMeansBadObject(t *testing.T) {
	for _, failure := range []error{context.Canceled, context.DeadlineExceeded} {
		for _, at := range []int{2, 3} {
			t.Run(failure.Error()+string(rune('0'+at)), func(t *testing.T) {
				body, k := golden(t)
				o, closer := output(body)
				rd := &Reader{trust: trust()}
				ctx := &verificationContext{Context: t.Context(), failAt: at, failure: failure}
				_, e := rd.verifyObject(ctx, ObjectRef{Key: k}, o)
				// verifyObject does not own Close; Fetch does. No network/client involved.
				if !errors.Is(e, failure) || errors.Is(e, ErrObject) || closer.closed {
					t.Fatal(e, ctx.calls)
				}
			})
		}
	}
}

func TestSDKListingRequiresExplicitConsistentBoundary(t *testing.T) {
	for _, mode := range []string{"missing", "count", "negative", "empty", "next", "valid"} {
		t.Run(mode, func(t *testing.T) {
			_, key := golden(t)
			xml := "<ListBucketResult/>"
			switch mode {
			case "count":
				xml = "<ListBucketResult><IsTruncated>false</IsTruncated><KeyCount>1</KeyCount></ListBucketResult>"
			case "negative":
				xml = "<ListBucketResult><IsTruncated>false</IsTruncated><KeyCount>-1</KeyCount></ListBucketResult>"
			case "empty":
				xml = "<ListBucketResult><IsTruncated>false</IsTruncated><KeyCount>0</KeyCount></ListBucketResult>"
			case "next":
				xml = "<ListBucketResult><IsTruncated>true</IsTruncated><KeyCount>0</KeyCount><NextContinuationToken>new</NextContinuationToken></ListBucketResult>"
			case "valid":
				xml = "<ListBucketResult><IsTruncated>false</IsTruncated><KeyCount>1</KeyCount><Contents><Key>" + key + "</Key><Size>20</Size><LastModified>2026-12-23T00:00:00Z</LastModified><ETag>tag</ETag></Contents></ListBucketResult>"
			}
			c := s3.NewFromConfig(aws.Config{Region: "us-west-2", Credentials: aws.AnonymousCredentials{}, RetryMaxAttempts: 1, HTTPClient: roundTrip(func(req *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/xml"}}, Body: io.NopCloser(strings.NewReader(xml)), Request: req}, nil
			})}, func(o *s3.Options) { o.BaseEndpoint = aws.String("https://synthetic.invalid"); o.UsePathStyle = true })
			rd, e := NewReader(c, trust(), time.Second)
			if e != nil {
				t.Fatal(e)
			}
			p, e := rd.ListPage(t.Context(), "old", 5)
			if mode == "missing" || mode == "count" || mode == "negative" {
				if !errors.Is(e, ErrListing) || p.Complete || len(p.Objects) != 0 {
					t.Fatal(p, e)
				}
			} else if e != nil || p.Complete == (mode == "next") {
				t.Fatal(p, e)
			}
		})
	}
}
