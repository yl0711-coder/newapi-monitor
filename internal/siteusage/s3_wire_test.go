package siteusage

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// Exercise the actual AWS SDK wire contract using loopback and synthetic
// credentials only. This test does not contact AWS or a live SLS endpoint.
func TestStageS3WireConditionalUploadAndReadback(t *testing.T) {
	a := archiveFor(t, "seed", "next", event(nil))
	mock := &s3WireFixture{path: "/staged-private/" + a.key, want: a.body}
	server := httptest.NewServer(mock)
	defer server.Close()
	cfg := aws.Config{
		Region: "us-west-2",
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "fixture-key", SecretAccessKey: "fixture-secret", Source: "offline-test"}, nil
		}),
		HTTPClient: server.Client(),
	}
	sdk := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(server.URL)
		o.UsePathStyle = true
	})
	archive, err := NewS3Archive(sdk, "staged-private")
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := archive.PutVerified(t.Context(), a.key, a.body, a.digest); err != nil {
			t.Fatal(err)
		}
	}
	mock.mu.Lock()
	defer mock.mu.Unlock()
	if mock.creates != 1 || mock.gets != 1 {
		t.Fatalf("unexpected wire write/read counts: %d/%d", mock.creates, mock.gets)
	}
}

type s3WireFixture struct {
	mu            sync.Mutex
	path          string
	want, object  []byte
	creates, gets int
}

func (m *s3WireFixture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if r.URL.Path != m.path {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	switch r.Method {
	case http.MethodPut:
		body, err := io.ReadAll(io.LimitReader(r.Body, MaxBatchBytes+1))
		if r.Header.Get("If-None-Match") != "*" || r.Header.Get("X-Amz-Checksum-Sha256") == "" || err != nil || !bytes.Equal(body, m.want) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if m.object != nil {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = io.WriteString(w, `<Error><Code>PreconditionFailed</Code></Error>`)
			return
		}
		m.object = body
		m.creates++
	case http.MethodGet:
		m.gets++
		_, _ = w.Write(m.object)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}
