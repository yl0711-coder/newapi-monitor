package exportcenter

import (
	"bytes"
	"context"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// tinyS3 implements the calls the exports use.
func tinyS3(t *testing.T) (*S3, map[string][]byte, map[string]http.Header, *int) {
	t.Helper()
	headers := map[string]http.Header{}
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
			headers[r.URL.Path] = r.Header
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
			headers[r.URL.Path] = r.Header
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
	return NewS3(client, "bucket", "exports/"), objects, headers, &aborted
}

func TestS3PutSizes(t *testing.T) {
	s, objects, headers, aborted := tinyS3(t)
	for _, size := range []int{0, 10, s3Part - 1, s3Part, s3Part + 1, 2 * s3Part, 2*s3Part + 7} {
		want := bytes.Repeat([]byte("abcdefg"), size/7+1)[:size]
		if err := s.Put(t.Context(), "f", "使用日志-202612.zip", bytes.NewReader(want)); err != nil {
			t.Fatal(size, err)
		}
		if !bytes.Equal(objects["/bucket/exports/f"], want) {
			t.Fatal("content differs at size", size, len(objects["/bucket/exports/f"]))
		}
		// The saved name travels with the file, in one piece or in parts.
		_, save, err := mime.ParseMediaType(headers["/bucket/exports/f"].Get("Content-Disposition"))
		if err != nil || save["filename"] != "使用日志-202612.zip" || headers["/bucket/exports/f"].Get("Cache-Control") != "private" {
			t.Fatal(size, err, headers["/bucket/exports/f"])
		}
	}
	got, err := s.Get(t.Context(), "f")
	if err != nil || len(got) != 2*s3Part+7 {
		t.Fatal(err, len(got))
	}
	broken := io.MultiReader(bytes.NewReader(make([]byte, s3Part+5)), failing{})
	if err := s.Put(t.Context(), "broken", "x.zip", broken); err == nil || *aborted != 1 || objects["/bucket/exports/broken"] != nil {
		t.Fatal("a broken file must not appear", err, *aborted)
	}
	if err := s.Delete(t.Context(), "f"); err != nil || objects["/bucket/exports/f"] != nil {
		t.Fatal(err)
	}
	if err := s.Put(t.Context(), "chunk", "", bytes.NewReader([]byte("x"))); err != nil || headers["/bucket/exports/chunk"].Get("Content-Disposition") != "" {
		t.Fatal(err)
	}
}

type failing struct{}

func (failing) Read([]byte) (int, error) { return 0, errors.New("source broke") }
