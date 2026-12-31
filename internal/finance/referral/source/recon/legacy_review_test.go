//go:build linux || darwin

package recon

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
)

func legacySource(p Permit) LegacyReviewSource {
	return LegacyReviewSource{Month: p.Month, Sequence: p.Sequence, ExpectedFactsSHA256: p.FactsSHA256, EndpointProof: "synthetic pinned endpoint", ObservedServiceBuild: "synthetic-serving-build", ApprovalRef: "synthetic-internal-only"}
}

func TestLegacyReviewKeepsIdentityUnknownAndCannotBecomeReceipt(t *testing.T) {
	p := permit()
	data := factBytes(basicRows()...)
	f := fixedArtifact(&p, data)
	v, err := ReviewLegacy(t.Context(), legacySource(p), f, nil)
	if err != nil || v.SiteID != "" || v.SourceEpoch != "" || v.Month != p.Month || v.Sequence != 2 || v.Basis != "fixed-close" || !strings.HasPrefix(v.ReceiptID, "legacy-review-") || validDigest(v.ReceiptID) || v.FactsSHA256 != hash(data) || v.EvidenceSHA256 != "" || v.Total != (Revenue{235000000, 12000000, 3, 1}) || v.Evidence != nil {
		t.Fatal("legacy review invented identity or changed facts", err)
	}
	a, dir := archiveFixture(t)
	if _, _, err = a.Read(t.Context(), v.ReceiptID); !errors.Is(err, ErrInvalid) || len(archiveEntries(t, dir)) != 1 {
		t.Fatal("legacy report became a business receipt", err)
	}
}

func TestLegacyFixedRejectsMissingApprovalAndChangedOriginals(t *testing.T) {
	for _, name := range []string{"endpoint", "approval", "service", "digest", "seq", "month", "extra-evidence", "header-seq", "header-digest", "duplicate-header", "shape", "cancelled"} {
		t.Run(name, func(t *testing.T) {
			p := permit()
			data := factBytes(basicRows()...)
			f := fixedArtifact(&p, data)
			source := legacySource(p)
			var evidence *Artifact
			ctx := t.Context()
			switch name {
			case "endpoint":
				source.EndpointProof = ""
			case "approval":
				source.ApprovalRef = ""
			case "service":
				source.ObservedServiceBuild = ""
			case "digest":
				source.ExpectedFactsSHA256 = strings.Repeat("f", 64)
			case "seq":
				source.Sequence = -1
			case "month":
				source.Month = "2026-1"
			case "extra-evidence":
				evidence = &Artifact{}
			case "header-seq":
				f.Header.Set("X-Recon-Close-Seq", "3")
			case "header-digest":
				f.Header.Set("X-Recon-Facts-SHA256", strings.Repeat("f", 64))
			case "duplicate-header":
				f.Header.Add("X-Recon-Close-Seq", "2")
			case "shape":
				data = append(data, []byte("truncated\n")...)
				f = fixedArtifact(&p, data)
				source = legacySource(p)
			case "cancelled":
				cancelled, cancel := context.WithCancel(ctx)
				cancel()
				ctx = cancelled
			}
			if v, err := ReviewLegacy(ctx, source, f, evidence); err == nil || v.ReceiptID != "" || len(v.Customers) != 0 {
				t.Fatal("invalid legacy input yielded partial review", err)
			}
		})
	}
}

func TestLegacyCurrentRequiresExactPairAndPreservesCoverage(t *testing.T) {
	for _, name := range []string{"valid", "facts-changed", "wrong-month", "cost-mismatch", "bad-coverage", "wrong-computed-header", "wrong-facts-header", "fixed-header", "missing-evidence"} {
		t.Run(name, func(t *testing.T) {
			p := permit()
			data := factBytes(basicRows()...)
			doc := auditDocument(data)
			if name == "cost-mismatch" {
				doc["users"].([]any)[0].(map[string]any)["actual_cost"] = 1
			}
			if name == "bad-coverage" {
				doc["usage"] = 42
			}
			f, a := pair(&p, data, doc)
			source := legacySource(p)
			evidence := &a
			switch name {
			case "facts-changed":
				f.Body = bytes.NewReader(append(data, '\n'))
			case "wrong-month":
				source.Month = "2026-12"
			case "wrong-computed-header":
				a.Header.Set("X-Recon-Computed-At", "1796140801")
			case "wrong-facts-header":
				a.Header.Set("X-Recon-Facts-SHA256", strings.Repeat("f", 64))
			case "fixed-header":
				f.Header.Set("X-Recon-Close-Seq", "2")
			case "missing-evidence":
				evidence = nil
			}
			v, err := ReviewLegacy(t.Context(), source, f, evidence)
			if name != "valid" {
				if err == nil || v.ReceiptID != "" {
					t.Fatal("accepted mismatched legacy pair", err)
				}
				return
			}
			if err != nil || v.SiteID != "" || v.SourceEpoch != "" || v.ComputedAt != 1796140800 || v.Evidence == nil || v.Evidence.Coverage.Expected != 720 || v.EvidenceSHA256 == "" || v.FactsSHA256 != hash(data) || v.Total.UsageMicro != 235000000 {
				t.Fatal("lost current evidence or invented identity", err)
			}
		})
	}
}
