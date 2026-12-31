//go:build unix

package recon

import (
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"io"
	"slices"
	"strconv"
	"time"
)

// LegacyReviewSource authorizes only internal inspection of identified legacy
// originals. EndpointProof records an independently verified transport/service,
// NOT a historical site/epoch binding. Never construct a business Permit from it.
type LegacyReviewSource struct {
	Month, ExpectedFactsSHA256, EndpointProof, ObservedServiceBuild, ApprovalRef string
	Sequence                                                                     int64
}

// LegacyReview deliberately exposes no Batch or Permit. Unknown historical
// identity stays unknown, and its prefixed review ID is not an archive receipt.
type LegacyReview struct {
	MonthlyReview
	FactsSHA256, EvidenceSHA256, ObservedServiceBuild string
}

// ReviewLegacy checks old fixed or current formats for internal review only,
// as allowed by the legacy evidence contract. It cannot admit facts, associate
// user IDs with a registered namespace, or authorize an agency publication.
func ReviewLegacy(ctx context.Context, source LegacyReviewSource, facts Artifact, evidence *Artifact) (LegacyReview, error) {
	if !text(source.EndpointProof, 160) || !text(source.ObservedServiceBuild, 160) || !text(source.ApprovalRef, 160) || source.Sequence < 0 ||
		source.ExpectedFactsSHA256 != "" && !validDigest(source.ExpectedFactsSHA256) || source.Sequence > 0 && source.ExpectedFactsSHA256 == "" {
		return LegacyReview{}, ErrInvalid
	}
	month, e := time.Parse("2006-01", source.Month)
	if e != nil || month.Format("2006-01") != source.Month || month.Year() < 2000 || month.Year() > 9999 {
		return LegacyReview{}, ErrInvalid
	}
	from := time.Date(month.Year(), month.Month(), 1, 0, 0, 0, 0, time.FixedZone("CST", 8*3600))
	b := Batch{Month: source.Month, Sequence: source.Sequence, From: from.Unix(), To: from.AddDate(0, 1, 0).Unix(), Basis: "fixed-close"}
	var auditBytes []byte
	var auditValue audit
	if source.Sequence > 0 {
		if evidence != nil || single(facts.Header, "X-Recon-Close-Seq") != strconv.FormatInt(source.Sequence, 10) || single(facts.Header, "X-Recon-Facts-SHA256") != source.ExpectedFactsSHA256 {
			return LegacyReview{}, ErrInvalid
		}
	} else {
		if evidence == nil || len(facts.Header.Values("X-Recon-Close-Seq")) != 0 || len(evidence.Header.Values("X-Recon-Close-Seq")) != 0 {
			return LegacyReview{}, ErrInvalid
		}
		b.Basis = "current-calculation"
		auditBytes, e = read(ctx, *evidence, "application/json")
		if e != nil {
			return LegacyReview{}, e
		}
		auditValue, e = parseAudit(auditBytes)
		if e != nil || auditValue.Month != source.Month || auditValue.Computed < b.From || single(evidence.Header, "X-Recon-Audit-Schema") != "1" ||
			single(evidence.Header, "X-Recon-Basis") != b.Basis || single(evidence.Header, "X-Recon-Computed-At") != strconv.FormatInt(auditValue.Computed, 10) || single(evidence.Header, "X-Recon-Facts-SHA256") != auditValue.Facts {
			return LegacyReview{}, ErrInvalid
		}
	}
	raw, e := read(ctx, facts, "text/csv")
	if e != nil || source.ExpectedFactsSHA256 != "" && digest(raw) != source.ExpectedFactsSHA256 || evidence != nil && digest(raw) != auditValue.Facts {
		return LegacyReview{}, ErrInvalid
	}
	r := csv.NewReader(bytes.NewReader(raw))
	r.FieldsPerRecord = len(header)
	h, e := r.Read()
	if e != nil || !slices.Equal(h, header) {
		return LegacyReview{}, ErrInvalid
	}
	for number := 1; ; number++ {
		if e := ctx.Err(); e != nil {
			return LegacyReview{}, e
		}
		columns, e := r.Read()
		if errors.Is(e, io.EOF) {
			break
		}
		if e != nil || number > maxRows {
			return LegacyReview{}, ErrInvalid
		}
		row, e := parseRow(number, columns)
		if e != nil {
			return LegacyReview{}, e
		}
		b.Rows = append(b.Rows, row)
	}
	if b.Users, b.Company, e = summarize(b.Rows); e != nil {
		return LegacyReview{}, e
	}
	if evidence != nil {
		if e = reconcile(&b, auditValue); e != nil {
			return LegacyReview{}, e
		}
	}
	factsHash, evidenceHash := digest(raw), ""
	if evidence != nil {
		evidenceHash = digest(auditBytes)
	}
	// This ID cannot pass Archive.Read / ReconSnapshot / import receipt checks.
	id := "legacy-review-" + digest([]byte(source.Month+"\n"+strconv.FormatInt(source.Sequence, 10)+"\n"+factsHash+"\n"+evidenceHash+"\n"+source.EndpointProof+"\n"+source.ApprovalRef))
	v, e := reviewMonth(ctx, id, b)
	if e != nil {
		return LegacyReview{}, e
	}
	return LegacyReview{MonthlyReview: v, FactsSHA256: factsHash, EvidenceSHA256: evidenceHash, ObservedServiceBuild: source.ObservedServiceBuild}, nil
}
