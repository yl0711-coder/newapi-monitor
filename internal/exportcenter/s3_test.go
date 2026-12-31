package exportcenter

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// tinyS3 implements the calls the exports use.
func tinyS3(t *testing.T) (*S3, map[string][]byte, *int) {
	t.Helper()
	var mu sync.Mutex
	objects, parts, aborted := map[string][]byte{}, map[string][]byte{}, 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		q := r.URL.Query()
		body, _ := io.ReadAll(r.Body)
		switch {
		case r.Method == http.MethodPost && q.Has("uploads"):
			parts[r.URL.Path] = nil
			_, _ = io.WriteString(w, "<InitiateMultipartUploadResult><UploadId>u</UploadId></InitiateMultipartUploadResult>")
		case r.Method == http.MethodPut && q.Has("uploadId"):
			parts[r.URL.Path] = append(parts[r.URL.Path], body...)
			w.Header().Set("ETag", `"e"`)
		case r.Method == http.MethodPost:
			objects[r.URL.Path] = parts[r.URL.Path]
			_, _ = io.WriteString(w, "<CompleteMultipartUploadResult><ETag>e</ETag></CompleteMultipartUploadResult>")
		case r.Method == http.MethodDelete && q.Has("uploadId"):
			aborted++
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodDelete:
			delete(objects, r.URL.Path)
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodPut:
			objects[r.URL.Path] = body
		default:
			_, _ = w.Write(objects[r.URL.Path])
		}
	}))
	t.Cleanup(srv.Close)
	client := s3.New(s3.Options{Region: "us-west-2", BaseEndpoint: aws.String(srv.URL), UsePathStyle: true, RetryMaxAttempts: 1,
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
		})})
	return NewS3(client, "bucket", "exports/"), objects, &aborted
}

func TestS3PutSizes(t *testing.T) {
	s, objects, aborted := tinyS3(t)
	for _, size := range []int{0, 10, s3Part - 1, s3Part, s3Part + 1, 2 * s3Part, 2*s3Part + 7} {
		want := bytes.Repeat([]byte("abcdefg"), size/7+1)[:size]
		if err := s.Put(t.Context(), "f", bytes.NewReader(want)); err != nil {
			t.Fatal(size, err)
		}
		if !bytes.Equal(objects["/bucket/exports/f"], want) {
			t.Fatal("content differs at size", size, len(objects["/bucket/exports/f"]))
		}
	}
	got, err := s.Get(t.Context(), "f")
	if err != nil || len(got) != 2*s3Part+7 {
		t.Fatal(err, len(got))
	}
	broken := io.MultiReader(bytes.NewReader(make([]byte, s3Part+5)), failing{})
	if err := s.Put(t.Context(), "broken", broken); err == nil || *aborted != 1 || objects["/bucket/exports/broken"] != nil {
		t.Fatal("a broken file must not appear", err, *aborted)
	}
	if err := s.Delete(t.Context(), "f"); err != nil || objects["/bucket/exports/f"] != nil {
		t.Fatal(err)
	}
	link, err := s.Link(t.Context(), "f", "使用日志 2026-12.zip", 5*time.Minute)
	if err != nil || !strings.Contains(link, "X-Amz-Expires=300") || !strings.Contains(link, "response-content-disposition=attachment") {
		t.Fatal(link, err)
	}
}

type failing struct{}

func (failing) Read([]byte) (int, error) { return 0, errors.New("source broke") }
