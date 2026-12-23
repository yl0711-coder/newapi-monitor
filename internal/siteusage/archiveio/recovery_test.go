package archiveio

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

func TestReaderRecoveryClassesNeverExposeSDKMessage(t *testing.T) {
	for _, code := range []string{"PreconditionFailed", "InvalidToken", "InvalidArgument", "NoSuchBucket", "AccessDenied", "InternalError"} {
		t.Run(code, func(t *testing.T) {
			_, key := golden(t)
			err := &smithy.GenericAPIError{Code: code, Message: "private credential or request data"}
			client := stub{get: func(context.Context, *s3.GetObjectInput) (*s3.GetObjectOutput, error) { return nil, err }, list: func(context.Context, *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) { return nil, err }}
			r, e := NewReader(client, trust(), time.Second)
			if e != nil {
				t.Fatal(e)
			}
			if r.Trust() != trust() {
				t.Fatal("lost binding")
			}
			_, e = r.Fetch(t.Context(), ObjectRef{Key: key})
			want := ErrFetch
			if code == "PreconditionFailed" {
				want = ErrChanged
			}
			if !errors.Is(e, want) || strings.Contains(e.Error(), "private") {
				t.Fatal(e)
			}
			for _, token := range []string{"", "old-token"} {
				_, e = r.ListPage(t.Context(), token, 10)
				want = ErrFetch
				if token != "" && (code == "InvalidToken" || code == "InvalidArgument") {
					want = ErrContinuationExpired
				}
				if !errors.Is(e, want) || strings.Contains(e.Error(), "private") {
					t.Fatal(e)
				}
			}
		})
	}
}

type finalErrorReader struct{ body []byte }

func (r *finalErrorReader) Read(p []byte) (int, error) {
	n := copy(p, r.body)
	r.body = r.body[n:]
	if len(r.body) == 0 {
		return n, errors.New("private checksum middleware error")
	}
	return n, nil
}

func TestReaderFullBytesBadChecksumIsNotTransientReadFailure(t *testing.T) {
	body, key := golden(t)
	obj, closer := output(body)
	closer.Reader = &finalErrorReader{body: body}
	obj.ChecksumSHA256 = aws.String(strings.Repeat("A", 44))
	r, e := NewReader(stub{get: func(context.Context, *s3.GetObjectInput) (*s3.GetObjectOutput, error) { return obj, nil }}, trust(), time.Second)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = r.Fetch(t.Context(), ObjectRef{Key: key}); !errors.Is(e, ErrObject) || !closer.closed {
		t.Fatal(e, closer.closed)
	}
}
