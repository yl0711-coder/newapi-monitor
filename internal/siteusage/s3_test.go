package siteusage

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"strconv"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

type archiveClient struct {
	put               *s3.PutObjectInput
	get               *s3.GetObjectInput
	putBody, readBody []byte
	putErr            error
	gets              int
}

func (c *archiveClient) PutObject(_ context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	c.put = in
	var err error
	c.putBody, err = io.ReadAll(in.Body)
	if err != nil {
		return nil, err
	}
	return &s3.PutObjectOutput{}, c.putErr
}

func (c *archiveClient) GetObject(_ context.Context, in *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	c.get = in
	c.gets++
	return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(c.readBody))}, nil
}

func TestS3ArchiveCreateOnlyAndExactReplay(t *testing.T) {
	a := archiveFor(t, "a", "b", event(nil))
	c := &archiveClient{readBody: a.body}
	s, err := NewS3Archive(c, "test-private-bucket")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.PutVerified(t.Context(), a.key, a.body, a.digest); err != nil {
		t.Fatal(err)
	}
	sum, _ := hex.DecodeString(a.digest)
	if c.gets != 0 || aws.ToString(c.put.IfNoneMatch) != "*" || aws.ToString(c.put.ChecksumSHA256) != base64.StdEncoding.EncodeToString(sum) ||
		!bytes.Equal(c.putBody, a.body) || aws.ToString(c.put.Key) != a.key {
		t.Fatal("write was not bounded to an exact create-only object")
	}
	c.putErr = &smithy.GenericAPIError{Code: "PreconditionFailed"}
	if err := s.PutVerified(t.Context(), a.key, a.body, a.digest); err != nil || c.gets != 1 || aws.ToString(c.get.Key) != a.key {
		t.Fatal("exact retry failed", err)
	}
	c.readBody = []byte("older conflicting object")
	if err := s.PutVerified(t.Context(), a.key, a.body, a.digest); !errors.Is(err, ErrConflict) {
		t.Fatal("existing conflict treated as a successful archive", err)
	}
}

func TestS3ArchiveRejectsForeignKeysAndOverflowWithoutImport(t *testing.T) {
	a := archiveFor(t, "a", "b", event(nil))
	c := &archiveClient{readBody: make([]byte, MaxBatchBytes+2)}
	s, _ := NewS3Archive(c, "test-private-bucket")
	for _, scope := range []string{"../" + a.key, "runtime/logs/" + strconv.Itoa(1)} {
		if _, err := s.FetchVerified(t.Context(), scope, a.digest); !errors.Is(err, ErrBatch) {
			t.Fatal("unsafe key reached the archive API", err)
		}
	}
	if c.gets != 0 {
		t.Fatal("out-of-scope read was sent to S3")
	}
	if _, err := s.FetchVerified(t.Context(), a.key, a.digest); !errors.Is(err, ErrConflict) {
		t.Fatal("unbounded read accepted", err)
	}
}

func TestS3ArchiveToSQLiteDoesNotLoseSourceEvidence(t *testing.T) {
	a := archiveFor(t, "a", "b", event(nil), Envelope{"smoke", fixture(map[string]any{"record_kind": "smoke"})})
	s, _ := NewS3Archive(&archiveClient{readBody: a.body}, "test-private-bucket")
	body, err := s.FetchVerified(t.Context(), a.key, a.digest)
	if err != nil {
		t.Fatal(err)
	}
	db := openTestStore(t, ":memory:")
	r, err := db.ImportArchive(t.Context(), a.key, a.digest, body)
	if err != nil || r.Imported != 1 || r.SmokeExcluded != 1 {
		t.Fatalf("lost transfer/import evidence: %+v, %v", r, err)
	}
}
