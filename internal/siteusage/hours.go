package siteusage

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"regexp"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// HoursKind is one closed hour as the source database holds it: its totals,
// and the price ratios of its records. A busy hour is sent as several records
// with the same totals, each carrying a part of the ratios. The usage record
// itself stays as it is, so its fingerprints and archives stay valid.
const (
	HoursKind      = "hours"
	MaxHoursBytes  = 256 << 10
	MaxHourPricing = 1000 // ratios in one record
	hkHoursPrefix  = "site-usage/v1/site=" + HongKongSite + "/hours/at="
)

var (
	ratioText     = regexp.MustCompile(`^-?[0-9]{1,20}(\.[0-9]{1,20})?([eE][+-]?[0-9]{1,3})?$`)
	billingSource = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)
)

// RecordPricing keeps ratios as the source's own decimal text. Nil means the
// source log does not have the value.
type RecordPricing struct {
	ID                  int64   `json:"id"`
	GroupRatio          *string `json:"group_ratio"`
	UserGroupRatio      *string `json:"user_group_ratio"`
	BillingSource       *string `json:"billing_source"`
	WalletQuotaDeducted *int64  `json:"wallet_quota_deducted"`
}

// HourTotals covers every consume and refund record of the hour, including
// internal ones Monitor leaves out of customer totals.
type HourTotals struct {
	ConsumeCount int64 `json:"consume_count"`
	ConsumeQuota int64 `json:"consume_quota"`
	RefundCount  int64 `json:"refund_count"`
	RefundQuota  int64 `json:"refund_quota"`
	MaxID        int64 `json:"max_id"` // 0 for an hour without records
}

type HourSnapshot struct {
	SchemaVersion int    `json:"schema_version"`
	Kind          string `json:"record_kind"`
	Site          string `json:"site_id"`
	CapturedAt    int64  `json:"captured_at"`
	HourStart     int64  `json:"hour_start"`
	HourTotals
	Pricing []RecordPricing `json:"pricing"`
}

func (s HourSnapshot) valid() bool {
	records := s.ConsumeCount + s.RefundCount
	if s.SchemaVersion != 1 || s.Kind != HoursKind || !ValidSite(s.Site) || s.HourStart <= 0 || s.HourStart%3600 != 0 ||
		s.CapturedAt < s.HourStart+3600 || s.CapturedAt > 9999999999 || s.Pricing == nil || len(s.Pricing) > MaxHourPricing ||
		s.ConsumeCount < 0 || s.RefundCount < 0 || records < int64(len(s.Pricing)) || s.MaxID < 0 || (records == 0) != (s.MaxID == 0) ||
		(s.ConsumeCount == 0 && s.ConsumeQuota != 0) || (s.RefundCount == 0 && s.RefundQuota != 0) {
		return false
	}
	seen := make(map[int64]bool, len(s.Pricing))
	for _, p := range s.Pricing {
		if p.ID <= 0 || p.ID > s.MaxID || seen[p.ID] || !validRatio(p.GroupRatio) || !validRatio(p.UserGroupRatio) ||
			(p.BillingSource != nil && !billingSource.MatchString(*p.BillingSource)) {
			return false
		}
		seen[p.ID] = true
	}
	return true
}

func validRatio(v *string) bool { return v == nil || ratioText.MatchString(*v) }

// DecodeHours accepts exactly the documented fields, like DecodeChannels.
func DecodeHours(expectedSite string, body []byte) (HourSnapshot, error) {
	var s HourSnapshot
	if len(body) == 0 || len(body) > MaxHoursBytes {
		return s, ErrRecord
	}
	top, err := exactFields(body, "schema_version", "record_kind", "site_id", "captured_at", "hour_start",
		"consume_count", "consume_quota", "refund_count", "refund_quota", "max_id", "pricing")
	if err != nil {
		return s, err
	}
	var items []json.RawMessage
	if json.Unmarshal(top["pricing"], &items) != nil {
		return s, ErrRecord
	}
	for _, item := range items {
		fields, err := flatFields(item)
		if err != nil || len(fields) != 5 || absent(fields, "id") {
			return s, ErrRecord
		}
		for _, key := range []string{"group_ratio", "user_group_ratio", "billing_source", "wallet_quota_deducted"} {
			if _, ok := fields[key]; !ok { // null is a value here: the source has none
				return s, ErrRecord
			}
		}
	}
	if json.Unmarshal(body, &s) != nil || !s.valid() || s.Site != expectedSite {
		return HourSnapshot{}, ErrRecord
	}
	return s, nil
}

func makeHoursArchive(s HourSnapshot) (archive, error) {
	if !s.valid() || s.Site != HongKongSite {
		return archive{}, ErrBatch
	}
	body, err := json.Marshal(s)
	if err != nil || len(body) > MaxHoursBytes {
		return archive{}, ErrBatch
	}
	digest := hashBytes(body)
	return archive{id: digest, key: fmt.Sprintf("%s%010d-%s.json", hkHoursPrefix, s.CapturedAt, digest), digest: digest, body: body}, nil
}

func (s *S3Archive) PutHours(ctx context.Context, snap HourSnapshot) error {
	a, err := makeHoursArchive(snap)
	if err != nil {
		return err
	}
	return s.putSnapshot(ctx, a, MaxHoursBytes)
}

func (r *ArchiveReader) fetchHours(ctx context.Context, key string) (HourSnapshot, error) {
	body, err := r.fetchSnapshot(ctx, key, MaxHoursBytes)
	if err != nil {
		return HourSnapshot{}, err
	}
	snap, err := DecodeHours(HongKongSite, body)
	if err != nil {
		return HourSnapshot{}, fmt.Errorf("hour snapshot: %w", ErrBatch)
	}
	if a, err := makeHoursArchive(snap); err != nil || a.key != key || !bytes.Equal(a.body, body) {
		return HourSnapshot{}, fmt.Errorf("hour snapshot: %w", ErrBatch)
	}
	return snap, nil
}

func (r *ArchiveReader) fetchSnapshot(ctx context.Context, key string, limit int64) ([]byte, error) {
	obj, err := r.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(r.bucket), Key: aws.String(key)})
	if err != nil {
		return nil, err
	}
	return readObject(obj, limit)
}
