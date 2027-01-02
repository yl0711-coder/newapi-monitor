package exportcenter

import (
	"bytes"
	"context"
	"errors"
	"io"
	"mime"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

const (
	s3Part     = 16 << 20 // 10,000 parts allow files up to 156 GB
	s3MaxChunk = 64 << 20
	s3Timeout  = 2 * time.Minute // one request
)

// S3 keeps exports in a private bucket, below a prefix.
type S3 struct {
	client         *s3.Client
	bucket, prefix string
}

func NewS3(client *s3.Client, bucket, prefix string) *S3 { return &S3{client, bucket, prefix} }

func (s *S3) key(k string) *string { return aws.String(s.prefix + k) }

// Put uploads in parts, holding one part in memory. Nothing becomes visible
// under the key when it fails. The name is what a browser saves the file as;
// it stays with the file, out of the download address.
func (s *S3) Put(ctx context.Context, key, name string, body io.Reader) error {
	var save *string
	if name != "" {
		save = aws.String(mime.FormatMediaType("attachment", map[string]string{"filename": name}))
	}
	kind, cache := aws.String("application/octet-stream"), aws.String("private")
	buf := make([]byte, s3Part)
	n, err := io.ReadFull(body, buf)
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		ctx, cancel := context.WithTimeout(ctx, s3Timeout)
		defer cancel()
		_, err = s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: &s.bucket, Key: s.key(key), Body: bytes.NewReader(buf[:n]),
			ContentDisposition: save, ContentType: kind, CacheControl: cache, ServerSideEncryption: types.ServerSideEncryptionAes256})
		return err
	}
	if err != nil {
		return err
	}
	// The client checksums every part with CRC32. S3 joins them only if the
	// upload was started with the same checksum type.
	up, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: &s.bucket, Key: s.key(key), ChecksumAlgorithm: types.ChecksumAlgorithmCrc32,
		ContentDisposition: save, ContentType: kind, CacheControl: cache, ServerSideEncryption: types.ServerSideEncryptionAes256})
	if err != nil {
		return err
	}
	parts, err := s.parts(ctx, key, up.UploadId, body, buf)
	if err == nil {
		_, err = s.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: &s.bucket, Key: s.key(key), UploadId: up.UploadId,
			MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}})
	}
	if err != nil {
		// The task may be stopping; still try to free the uploaded parts.
		abort, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		_, abortErr := s.client.AbortMultipartUpload(abort, &s3.AbortMultipartUploadInput{Bucket: &s.bucket, Key: s.key(key), UploadId: up.UploadId})
		return errors.Join(err, abortErr)
	}
	return nil
}

func (s *S3) parts(ctx context.Context, key string, upload *string, body io.Reader, buf []byte) ([]types.CompletedPart, error) {
	var parts []types.CompletedPart
	for n, last := len(buf), false; n > 0; {
		number := aws.Int32(int32(len(parts) + 1)) //nolint:gosec // S3 refuses part 10,001
		one, cancel := context.WithTimeout(ctx, s3Timeout)
		out, err := s.client.UploadPart(one, &s3.UploadPartInput{Bucket: &s.bucket, Key: s.key(key), UploadId: upload, PartNumber: number, Body: bytes.NewReader(buf[:n])})
		cancel()
		if err != nil {
			return nil, err
		}
		parts = append(parts, types.CompletedPart{ETag: out.ETag, PartNumber: number, ChecksumCRC32: out.ChecksumCRC32})
		if last {
			break
		}
		n, err = io.ReadFull(body, buf)
		last = errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
		if err != nil && !last {
			return nil, err
		}
	}
	return parts, nil
}

func (s *S3) Get(ctx context.Context, key string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, s3Timeout)
	defer cancel()
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: s.key(key)})
	if err != nil {
		return nil, err
	}
	defer out.Body.Close()
	b, err := io.ReadAll(io.LimitReader(out.Body, s3MaxChunk+1))
	if err == nil && len(b) > s3MaxChunk {
		err = errChunkDamaged
	}
	return b, err
}

func (s *S3) Delete(ctx context.Context, key string) error {
	_, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &s.bucket, Key: s.key(key)})
	return err
}
