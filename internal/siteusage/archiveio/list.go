package archiveio

import (
	"context"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
)

type Candidate = su.ArchiveCandidate
type Page = su.ArchivePage

// ListPage returns exactly one bounded observation, with no hidden progress or
// goroutines. Future discovery must atomically persist ALL jobs and Next under
// its writer fence. Complete is a transport scan boundary, NOT source coverage.
// After Complete, start again with empty token (hash keys have no time order).
// On an invalid/expired token caller restarts safely from empty, not from a key.
// Unexpected objects are explicit quarantine candidates, never silently skipped.
func (r *Reader) ListPage(ctx context.Context, token string, limit int32) (Page, error) {
	var zero Page
	if r == nil || r.client == nil || !boundedText(token, 4096) || limit < 1 || limit > 500 {
		return zero, ErrListing
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	if ctx.Err() != nil {
		return zero, ctx.Err()
	}
	in := &s3.ListObjectsV2Input{Bucket: aws.String(r.trust.Bucket), Prefix: aws.String(r.trust.Prefix), MaxKeys: aws.Int32(limit)}
	if token != "" {
		in.ContinuationToken = aws.String(token)
	}
	obj, e := r.client.ListObjectsV2(ctx, in)
	if ctx.Err() != nil {
		return zero, ctx.Err()
	}
	if e != nil {
		if token != "" && (apiCode(e) == "InvalidToken" || apiCode(e) == "InvalidArgument") {
			return zero, ErrContinuationExpired
		}
		return zero, ErrFetch
	}
	if obj == nil || obj.IsTruncated == nil || len(obj.Contents) > int(limit) ||
		len(obj.CommonPrefixes) != 0 || obj.KeyCount != nil && int(*obj.KeyCount) != len(obj.Contents) ||
		obj.Name != nil && *obj.Name != r.trust.Bucket || obj.Prefix != nil && *obj.Prefix != r.trust.Prefix ||
		obj.ContinuationToken != nil && *obj.ContinuationToken != token || aws.ToString(obj.Delimiter) != "" {
		return zero, ErrListing
	}
	out := Page{Objects: make([]Candidate, 0, len(obj.Contents)), Complete: !aws.ToBool(obj.IsTruncated)}
	if !out.Complete {
		out.Next = aws.ToString(obj.NextContinuationToken)
		if out.Next == "" || out.Next == token || !boundedText(out.Next, 4096) {
			return zero, ErrListing
		}
	} else if aws.ToString(obj.NextContinuationToken) != "" {
		return zero, ErrListing
	}
	seen := map[string]bool{}
	for _, item := range obj.Contents {
		key, tag := aws.ToString(item.Key), aws.ToString(item.ETag)
		if key == "" || !boundedText(key, 2048) || !boundedText(tag, 1024) || seen[key] || item.Size == nil || *item.Size < 0 || item.LastModified == nil {
			return zero, ErrListing
		}
		seen[key] = true
		out.Objects = append(out.Objects, Candidate{Key: key, ETag: tag, Size: *item.Size, ModifiedAt: *item.LastModified,
			Unexpected: wirev1.BatchIDFromKey(key) == "" || *item.Size == 0 || *item.Size > wirev1.MaxBatchBytes})
	}
	return out, nil
}
