package pgstore

import (
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
	"strings"
	"testing"
)

//go:embed testdata/usage-v1.json
var importVector []byte

func TestPrepareImportLegacyHourSetsAndCopy(t *testing.T) {
	var g []struct {
		Body         wirev1.Batch
		Fingerprints []string
	}
	if e := json.Unmarshal(importVector, &g); e != nil {
		t.Fatal(e)
	}
	tr := wirev1.Trust{Scope: su.Scope{SiteID: su.HongKongSite, SourceEpoch: 1}, BindingID: "unit", Bucket: "test", Prefix: wirev1.NamespacePrefix, Binding: g[0].Body.Binding}
	verify := func(b wirev1.Batch) wirev1.Verified {
		body, e := json.Marshal(b)
		if e != nil {
			t.Fatal(e)
		}
		ident, _ := json.Marshal(struct {
			Binding  wirev1.Binding
			From, To string
		}{b.Binding, b.FromCursor, b.ToCursor})
		id, sum := sha256.Sum256(ident), sha256.Sum256(body)
		v, e := wirev1.Verify(t.Context(), tr, tr.Bucket, wirev1.NamespacePrefix+"batch="+hex.EncodeToString(id[:])+".json", hex.EncodeToString(sum[:]), body)
		if e != nil {
			t.Fatal(e)
		}
		return v
	}
	b := g[0].Body
	for order := 0; order < 2; order++ {
		p, e := prepareImport(verify(b))
		if e != nil {
			t.Fatal(e)
		}
		if len(p.records) != 5 || len(p.hours) != 2 || p.hours[0] != 1797728400 || p.hours[1] != 1797732000 || p.hourCount[p.hours[0]] != 4 || p.hourCount[p.hours[1]] != 1 {
			t.Fatal("wrong hour set")
		}
		sum := sha256.New()
		for _, fp := range g[0].Fingerprints[:4] {
			raw, e := hex.DecodeString(fp)
			if e != nil {
				t.Fatal(e)
			}
			_, _ = sum.Write(raw)
		}
		if hex.EncodeToString(p.hourDigest[p.hours[0]]) != hex.EncodeToString(sum.Sum(nil)) {
			t.Fatal("not sorted legacy fingerprint sequence")
		}
		for i, j := 0, len(b.Records)-1; i < j; i, j = i+1, j-1 {
			b.Records[i], b.Records[j] = b.Records[j], b.Records[i]
		}
	}
}
func TestPrepareImportRefusesZeroVerifiedInput(t *testing.T) {
	if _, e := prepareImport(wirev1.Verified{}); e == nil {
		t.Fatal("unverified input accepted")
	}
}

func TestImportStorageErrorPreservesCauseWithoutRowDetail(t *testing.T) {
	cause := errors.New("private source row")
	e := importStorageError{cause}
	if strings.Contains(e.Error(), "private") || !errors.Is(e, cause) {
		t.Fatal("row leaked or cause lost")
	}
}
