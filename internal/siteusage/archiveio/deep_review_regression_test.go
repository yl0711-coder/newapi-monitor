package archiveio

import (
	"fmt"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestDeepListSDK(t *testing.T) {
	for _, p := range []struct {
		name, extra string
		ok          bool
	}{
		{"consistent", "<Name>synthetic-usage</Name><ContinuationToken>old</ContinuationToken><Prefix>" + trust().Prefix + "</Prefix>", true},
		{"no_echo", "", true}, {"bucket", "<Name>other</Name>", false}, {"prefix", "<Prefix>different/</Prefix>", false},
		{"cursor", "<ContinuationToken>other</ContinuationToken>", false}, {"delimiter", "<Delimiter>/</Delimiter>", false},
		{"bad_flag", "<IsTruncated>invalid</IsTruncated>", false}, {"next", "<NextContinuationToken>unused</NextContinuationToken>", false},
		{"token_echo_escape", "<ContinuationToken>old</ContinuationToken><CommonPrefixes><Prefix>some/</Prefix></CommonPrefixes>", false},
		{"malformed", "<KeyCount>1", false}, {"count", "<KeyCount>2</KeyCount>", false},
	} {
		t.Run(p.name, func(t *testing.T) {
			x := "<ListBucketResult><IsTruncated>false</IsTruncated><KeyCount>0</KeyCount>" + p.extra + "</ListBucketResult>"
			s := s3.NewFromConfig(aws.Config{Region: "us-west-2", Credentials: aws.AnonymousCredentials{}, RetryMaxAttempts: 1, HTTPClient: roundTrip(func(r *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/xml"}}, Body: io.NopCloser(strings.NewReader(x)), Request: r}, nil
			})}, func(o *s3.Options) { o.BaseEndpoint = aws.String("https://synthetic.invalid"); o.UsePathStyle = true })
			rd, e := NewReader(s, trust(), time.Second)
			if e != nil {
				t.Fatal(e)
			}
			got, e := rd.ListPage(t.Context(), "old", 5)
			t.Log(got.Complete, e)
			if (e == nil) != p.ok || got.Complete != p.ok {
				t.Error("wrong scan boundary")
			}
		})
	}
}
func TestDeepTruncation(t *testing.T) {
	body, k := golden(t)
	for _, i := range []int{0, 1, len(body) / 2, len(body) - 1, len(body)} {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			o, cl := output(body)
			cl.Reader = strings.NewReader(string(body[:i]))
			rd := &Reader{trust: trust()}
			_, e := rd.verifyObject(t.Context(), ObjectRef{Key: k}, o)
			t.Logf("actual=%d advertised=%d err=%v", i, len(body), e)
			if (i == len(body)) != (e == nil) {
				t.Error("partial accepted or full denied")
			}
		})
	}
}
