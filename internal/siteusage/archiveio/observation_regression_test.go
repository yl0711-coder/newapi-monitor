package archiveio

import (
	"errors"
	"github.com/aws/aws-sdk-go-v2/aws"
	"testing"
	"time"
)

func TestObservedMetadataPrecedesCorruption(t *testing.T) {
	for _, mode := range []string{"valid", "optional_tag", "time_and_bad_sha", "tag_and_bad_size", "time_and_bad_type", "missing_time", "missing_size", "same_bad_sha", "same_bad_type", "same_short_body", "no_observation_bad_sha", "incomplete_pin"} {
		t.Run(mode, func(t *testing.T) {
			body, key := golden(t)
			o, closer := output(body)
			at := time.Unix(1797732000, 0)
			o.LastModified = aws.Time(at)
			ref := ObjectRef{Key: key, ETag: aws.ToString(o.ETag), Size: int64(len(body)), ModifiedAt: at}
			changed := false
			switch mode {
			case "optional_tag":
				ref.ETag = ""
			case "time_and_bad_sha":
				o.LastModified = aws.Time(at.Add(time.Second))
				o.ChecksumSHA256 = aws.String("invalid")
				changed = true
			case "tag_and_bad_size":
				o.ETag = aws.String("new")
				o.ContentLength = aws.Int64(0)
				changed = true
			case "time_and_bad_type":
				o.LastModified = aws.Time(at.Add(time.Second))
				o.ChecksumType = "COMPOSITE"
				changed = true
			case "missing_time":
				o.LastModified = nil
				changed = true
			case "missing_size":
				o.ContentLength = nil
				changed = true
			case "same_bad_sha":
				o.ChecksumSHA256 = aws.String("invalid")
			case "same_bad_type":
				o.ChecksumType = "COMPOSITE"
			case "same_short_body":
				o.ContentLength = aws.Int64(int64(len(body) + 1))
				ref.Size = *o.ContentLength
			case "no_observation_bad_sha":
				ref.Size = 0
				ref.ModifiedAt = time.Time{}
				o.ChecksumSHA256 = aws.String("invalid")
			case "incomplete_pin":
				ref.ModifiedAt = time.Time{}
			}
			if mode == "incomplete_pin" {
				if ref.valid() {
					t.Fatal("partial pin accepted")
				}
				return
			}
			rd := &Reader{trust: trust()}
			ev, e := rd.verifyObject(t.Context(), ref, o)
			// verifyObject is the decoding helper; Fetch owns and closes the body.
			if eClose := closer.Close(); eClose != nil {
				t.Fatal(eClose)
			}
			if changed {
				if !errors.Is(e, ErrChanged) || errors.Is(e, ErrObject) || ev.Archive.BatchID() != "" {
					t.Fatal("changed observation misclassified", ev, e)
				}
				return
			}
			if mode == "valid" || mode == "optional_tag" {
				if e != nil || ev.Archive.BatchID() == "" || ev.ETag != aws.ToString(o.ETag) {
					t.Fatal(ev, e)
				}
				return
			}
			if !errors.Is(e, ErrObject) || ev.Archive.BatchID() != "" {
				t.Fatal("corruption swallowed", ev, e)
			}
		})
	}
}
