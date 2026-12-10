package siteusage

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

const hkArchivePrefix = "site-usage/v1/site=" + HongKongSite + "/batch="

type S3Objects interface {
	PutObject(context.Context, *s3.PutObjectInput, ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	GetObject(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error)
}

// S3Archive has no ability to list or delete objects or to update a cursor.
// The deployment must supply a private bucket and a prefix-scoped role.
type S3Archive struct {
	client S3Objects
	bucket string
}

func NewS3Archive(client S3Objects, bucket string) (*S3Archive, error) {
	if client == nil || bucket == "" || bucket != strings.TrimSpace(bucket) {
		return nil, ErrBatch
	}
	return &S3Archive{client: client, bucket: bucket}, nil
}

func validDigest(s string) bool {
	if len(s) != 64 || strings.ToLower(s) != s {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

func validArchiveLocation(key, digest string) bool {
	batch, ok := strings.CutPrefix(key, hkArchivePrefix)
	id, end := strings.CutSuffix(batch, ".json")
	return ok && end && validDigest(id) && validDigest(digest)
}

// PutVerified allows create-only writes. A retry after a successful but
// unacknowledged upload must independently verify the existing object bytes.
func (s *S3Archive) PutVerified(ctx context.Context, key string, body []byte, digest string) error {
	if _, _, err := checkArchive(key, digest, body); err != nil {
		return err
	}
	sum, _ := hex.DecodeString(digest)
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(s.bucket), Key: aws.String(key), Body: bytes.NewReader(body),
		IfNoneMatch: aws.String("*"), ContentType: aws.String("application/json"), ContentLength: aws.Int64(int64(len(body))),
		ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(sum)),
	})
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) && apiErr.ErrorCode() == "PreconditionFailed" {
		_, err = s.FetchVerified(ctx, key, digest)
	}
	return err
}

// FetchVerified reads one exact object, bounded even if ContentLength is absent.
// digest comes from the batch acknowledgement, not untrusted object metadata.
func (s *S3Archive) FetchVerified(ctx context.Context, key, digest string) ([]byte, error) {
	if !validArchiveLocation(key, digest) {
		return nil, ErrBatch
	}
	obj, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key)})
	if err != nil {
		return nil, err
	}
	if obj == nil || obj.Body == nil {
		return nil, ErrBatch
	}
	defer obj.Body.Close()
	if obj.ContentLength != nil && (*obj.ContentLength < 1 || *obj.ContentLength > MaxBatchBytes) {
		return nil, ErrBatch
	}
	body, err := io.ReadAll(io.LimitReader(obj.Body, MaxBatchBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) == 0 || len(body) > MaxBatchBytes || (obj.ContentLength != nil && *obj.ContentLength != int64(len(body))) ||
		hashBytes(body) != digest {
		return nil, ErrConflict
	}
	return body, nil
}

var _ Sink = (*S3Archive)(nil)
