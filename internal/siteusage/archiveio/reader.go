// Package archiveio provides opt-in, bounded read-only S3 operations. It opens
// no clients or workers on import and never reads default AWS configuration.
package archiveio

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
)

var (
	ErrConfig              = errors.New("usage archive reader configuration invalid")
	ErrFetch               = errors.New("usage archive read unavailable")
	ErrObject              = errors.New("usage archive object verification failed")
	ErrListing             = errors.New("usage archive listing invalid")
	ErrChanged             = errors.New("usage archive observation changed")
	ErrContinuationExpired = errors.New("usage archive continuation rejected")
)

type Client interface {
	GetObject(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	ListObjectsV2(context.Context, *s3.ListObjectsV2Input, ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
}
type Reader struct {
	client  Client
	trust   wirev1.Trust
	timeout time.Duration
}

// Trust identifies the immutable configured transport, not credentials.
func (r *Reader) Trust() wirev1.Trust {
	if r == nil {
		return wirev1.Trust{}
	}
	return r.trust
}

func NewReader(c Client, t wirev1.Trust, timeout time.Duration) (*Reader, error) {
	if c == nil || t.Validate() != nil || timeout < time.Millisecond || timeout > 30*time.Second {
		return nil, ErrConfig
	}
	return &Reader{client: c, trust: t, timeout: timeout}, nil
}

// ObjectRef is transport metadata, not a content digest. IfMatch detects a
// changed object after discovery; version pins an explicitly known version.
type ObjectRef struct {
	Key, VersionID, ETag string
	// Size and ModifiedAt jointly pin a discovered observation. Zero values
	// retain the standalone reader API; intake always supplies both.
	Size       int64
	ModifiedAt time.Time
}

func boundedText(v string, n int) bool { return len(v) <= n && !strings.ContainsAny(v, "\x00\r\n") }
func (o ObjectRef) valid() bool {
	return wirev1.BatchIDFromKey(o.Key) != "" && boundedText(o.VersionID, 1024) && boundedText(o.ETag, 1024) &&
		(o.Size == 0 && o.ModifiedAt.IsZero() || o.Size > 0 && o.Size <= wirev1.MaxBatchBytes && !o.ModifiedAt.IsZero())
}

type Evidence struct {
	Archive         wirev1.Verified
	VersionID, ETag string
	Size            int64
	ModifiedAt      time.Time
}

// Fetch performs no DB transaction. Only full-object SHA-256 is accepted, never
// ETag as a hash. Errors omit raw SDK text, object bytes and credentials.
func (r *Reader) Fetch(ctx context.Context, ref ObjectRef) (Evidence, error) {
	var zero Evidence
	if r == nil || r.client == nil || !ref.valid() {
		return zero, ErrObject
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	if e := ctx.Err(); e != nil {
		return zero, e
	}
	in := &s3.GetObjectInput{Bucket: aws.String(r.trust.Bucket), Key: aws.String(ref.Key), ChecksumMode: types.ChecksumModeEnabled}
	if ref.VersionID != "" {
		in.VersionId = aws.String(ref.VersionID)
	}
	if ref.ETag != "" {
		in.IfMatch = aws.String(ref.ETag)
	}
	obj, e := r.client.GetObject(ctx, in)
	if obj != nil && obj.Body != nil {
		defer obj.Body.Close()
	}
	if ctx.Err() != nil {
		return zero, ctx.Err()
	}
	if e != nil {
		if apiCode(e) == "PreconditionFailed" {
			return zero, ErrChanged
		}
		return zero, ErrFetch
	}
	if obj == nil {
		return zero, ErrFetch
	}
	return r.verifyObject(ctx, ref, obj)
}

func (r *Reader) verifyObject(ctx context.Context, ref ObjectRef, o *s3.GetObjectOutput) (Evidence, error) {
	var zero Evidence
	// Classify the response against the observation BEFORE judging its body.
	// A changed response cannot prove that the earlier observed file is bad.
	if ref.VersionID != "" && aws.ToString(o.VersionId) != ref.VersionID || ref.ETag != "" && aws.ToString(o.ETag) != ref.ETag ||
		ref.Size > 0 && (o.ContentLength == nil || *o.ContentLength != ref.Size || o.LastModified == nil || !ref.ModifiedAt.Equal(*o.LastModified)) {
		return zero, ErrChanged
	}
	if o.Body == nil || o.ContentLength == nil || *o.ContentLength < 1 || *o.ContentLength > wirev1.MaxBatchBytes ||
		o.ChecksumType != "" && o.ChecksumType != types.ChecksumTypeFullObject {
		return zero, ErrObject
	}
	body, e := io.ReadAll(io.LimitReader(o.Body, wirev1.MaxBatchBytes+1))
	if ctx.Err() != nil {
		return zero, ctx.Err()
	}
	if int64(len(body)) != *o.ContentLength {
		if e != nil {
			return zero, ErrFetch
		}
		return zero, ErrObject
	}
	sum := sha256.Sum256(body)
	if aws.ToString(o.ChecksumSHA256) != base64.StdEncoding.EncodeToString(sum[:]) {
		return zero, ErrObject
	}
	if e != nil {
		return zero, ErrFetch
	}
	verified, e := wirev1.Verify(ctx, r.trust, r.trust.Bucket, ref.Key, hex.EncodeToString(sum[:]), body)
	if e != nil {
		if errors.Is(e, context.Canceled) || errors.Is(e, context.DeadlineExceeded) {
			return zero, e
		}
		return zero, errors.Join(ErrObject, e)
	}
	out := Evidence{Archive: verified, VersionID: aws.ToString(o.VersionId), ETag: aws.ToString(o.ETag), Size: int64(len(body))}
	if !boundedText(out.VersionID, 1024) || !boundedText(out.ETag, 1024) {
		return zero, ErrObject
	}
	if o.LastModified != nil {
		out.ModifiedAt = *o.LastModified
	}
	return out, nil
}
