package wirev1

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"strings"
	"testing"

	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

type legacyGolden struct {
	Body            json.RawMessage
	Key, Digest, ID string
	Fingerprints    []string
}

func TestCanonicalObjectKeys(t *testing.T) {
	g := goldens(t)[0]
	if BatchIDFromKey(g.Key) != g.ID {
		t.Fatal("valid key rejected")
	}
	for _, key := range []string{g.Key + "x", strings.ToUpper(g.Key), strings.Replace(g.Key, "aliyun-hk", "main", 1), NamespacePrefix + "batch=" + strings.Repeat("a", 63) + ".json", NamespacePrefix + "batch=" + strings.Repeat("g", 64) + ".json", g.Key + "/../", g.Key + "?version=x"} {
		if BatchIDFromKey(key) != "" {
			t.Fatal("invalid key accepted")
		}
	}
}

func goldens(t *testing.T) []legacyGolden {
	t.Helper()
	data, e := os.ReadFile("testdata/legacy-v1.json")
	if e != nil {
		t.Fatal(e)
	}
	var gs []legacyGolden
	if e = json.Unmarshal(data, &gs); e != nil || len(gs) != 2 {
		t.Fatal(e)
	}
	return gs
}
func trusted() Trust {
	return Trust{Scope: su.Scope{SiteID: su.HongKongSite, SourceEpoch: 1}, BindingID: "hk_first",
		Bucket: "synthetic-usage", Prefix: NamespacePrefix, Binding: Binding{HongKongSite, "example-hk-project", "hk-usage", 0}}
}
func TestLegacyReceiverBytesAndFingerprintMatch(t *testing.T) {
	var total, smoke int
	for _, g := range goldens(t) {
		v, e := Verify(t.Context(), trusted(), trusted().Bucket, g.Key, g.Digest, g.Body)
		if e != nil {
			t.Fatal(e)
		}
		b, e := v.Batch()
		if e != nil {
			t.Fatal(e)
		}
		a, e := makeArchive(b)
		if e != nil {
			t.Fatal(e)
		}
		if string(a.body) != string(g.Body) || a.id != g.ID || a.digest != g.Digest || v.BatchID() != g.ID || v.ObjectKey() != g.Key || v.Digest() != g.Digest {
			t.Fatal("legacy bytes changed")
		}
		total += len(b.Records)
		smoke += b.SmokeExcluded
		for i, r := range b.Records {
			fp, e := r.Fingerprint()
			if e != nil || fp != g.Fingerprints[i] {
				t.Fatal("fingerprint changed", i, e)
			}
			if r.Kind != "usage" || r.SourceLogID == 103 {
				t.Fatal("smoke fact")
			}
		}
	}
	if total != 6 || smoke != 1 {
		t.Fatal(total, smoke)
	}
}
func TestTrustedBindingRejectsWrongSourceBeforeImport(t *testing.T) {
	g := goldens(t)[0]
	cases := map[string]func(*Trust){
		"site":     func(v *Trust) { v.Scope.SiteID = su.MainSite },
		"epoch":    func(v *Trust) { v.Scope.SourceEpoch = 2 },
		"no_epoch": func(v *Trust) { v.Scope.SourceEpoch = 0 },
		"id":       func(v *Trust) { v.BindingID = "" },
		"bucket":   func(v *Trust) { v.Bucket = "other" },
		"prefix":   func(v *Trust) { v.Prefix = "other/" },
		"project":  func(v *Trust) { v.Binding.Project = "other-project" },
		"shard":    func(v *Trust) { v.Binding.ShardID = 1 },
		"store":    func(v *Trust) { v.Binding.Logstore = "hk-newapi" },
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			tr := trusted()
			change(&tr)
			v, e := Verify(t.Context(), tr, trusted().Bucket, g.Key, g.Digest, g.Body)
			if !errors.Is(e, ErrTrust) || v.BatchID() != "" {
				t.Fatal(e)
			}
		})
	}
}
func TestArchiveRejectsAmbiguityEvenWithMatchingDigest(t *testing.T) {
	g := goldens(t)[0]
	for name, body := range map[string][]byte{
		"empty":      nil,
		"extra":      []byte(strings.Replace(string(g.Body), "\"schema_version\":1", "\"private\":\"secret\",\"schema_version\":1", 1)),
		"duplicate":  []byte(strings.Replace(string(g.Body), "\"quota\":4", "\"quota\":99,\"quota\":4", 1)),
		"case":       []byte(strings.Replace(string(g.Body), "\"model\":", "\"Model\":", 1)),
		"null":       []byte(strings.Replace(string(g.Body), "\"quota\":4", "\"quota\":null", 1)),
		"fraction":   []byte(strings.Replace(string(g.Body), "\"quota\":4", "\"quota\":4.0", 1)),
		"utf8":       append(append([]byte(nil), g.Body...), 0xff),
		"whitespace": append(append([]byte(nil), g.Body...), ' '),
		"too_large":  []byte(strings.Repeat(" ", MaxBatchBytes+1)),
	} {
		t.Run(name, func(t *testing.T) {
			v, e := Verify(t.Context(), trusted(), trusted().Bucket, g.Key, hashBytes(body), body)
			if e == nil || v.BatchID() != "" || strings.Contains(e.Error(), "secret") {
				t.Fatal("invalid archive accepted or leaked")
			}
		})
	}
	if _, e := Verify(t.Context(), trusted(), trusted().Bucket, g.Key, strings.Repeat("0", 64), g.Body); e == nil {
		t.Fatal("bad digest")
	}
	if _, e := Verify(t.Context(), trusted(), trusted().Bucket, g.Key+"x", g.Digest, g.Body); e == nil {
		t.Fatal("bad key")
	}
}
func TestVerifiedInputOwnsPointersAndBytes(t *testing.T) {
	g := goldens(t)[0]
	v, e := Verify(t.Context(), trusted(), trusted().Bucket, g.Key, g.Digest, g.Body)
	if e != nil {
		t.Fatal(e)
	}
	b, e := v.Batch()
	if e != nil {
		t.Fatal(e)
	}
	*b.Records[0].CacheReadTokens = 99
	*b.Records[0].ChannelName = "changed"
	b.Records[0].Quota = 99
	for i := range g.Body {
		g.Body[i] = 0
	}
	b, e = v.Batch()
	if e != nil || b.Records[0].Quota != 4 || *b.Records[0].CacheReadTokens != 0 || *b.Records[0].ChannelName != "演示甲" {
		t.Fatal("mutable input", e)
	}
	if _, e = (Verified{}).Batch(); !errors.Is(e, ErrTrust) {
		t.Fatal(e)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, e = Verify(ctx, trusted(), "", "", "", nil); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
}
func TestPGTextAndSourceIntegerLimits(t *testing.T) {
	g := goldens(t)[0]
	var original Batch
	if e := json.Unmarshal(g.Body, &original); e != nil {
		t.Fatal(e)
	}
	r := original.Records[0]
	for _, field := range []string{"group", "model", "request", "channel"} {
		t.Run(field, func(t *testing.T) {
			b := original
			b.Records = []Record{r}
			switch field {
			case "group":
				b.Records[0].Group = "x\x00y"
			case "model":
				b.Records[0].Model = "x\x00y"
			case "request":
				b.Records[0].RequestID = "x\x00y"
			case "channel":
				s := "x\x00y"
				b.Records[0].ChannelName = &s
			}
			a, e := makeArchive(b)
			if e != nil {
				t.Fatal("legacy fixture", e)
			}
			if _, e = Verify(t.Context(), trusted(), trusted().Bucket, a.key, a.digest, a.body); !errors.Is(e, ErrRecord) {
				t.Fatal("NUL not rejected", e)
			}
		})
	}
	original.Records = []Record{r}
	original.Records[0].SourceLogID = math.MaxInt64
	original.Records[0].UserID = 0
	original.Records[0].Quota = math.MinInt64
	original.Records[0].EventType = "refund"
	a, e := makeArchive(original)
	if e != nil {
		t.Fatal(e)
	}
	v, e := Verify(t.Context(), trusted(), trusted().Bucket, a.key, a.digest, a.body)
	if e != nil {
		t.Fatal(e)
	}
	b, e := v.Batch()
	if e != nil || b.Records[0].SourceLogID != math.MaxInt64 || b.Records[0].Quota != math.MinInt64 || b.Records[0].UserID != 0 {
		t.Fatal("integer loss", e)
	}
}

func TestArchiveBatchBoundsAndSmokeOnly(t *testing.T) {
	g := goldens(t)[0]
	var b Batch
	if e := json.Unmarshal(g.Body, &b); e != nil {
		t.Fatal(e)
	}
	r := b.Records[0]
	b.SmokeExcluded = 0
	b.Records = make([]Record, MaxBatchRecords)
	for i := range b.Records {
		b.Records[i] = r
	}
	a, e := makeArchive(b)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = Verify(t.Context(), trusted(), trusted().Bucket, a.key, a.digest, a.body); e != nil {
		t.Fatal(e)
	}
	b.Records = append(b.Records, r)
	if _, e = makeArchive(b); e == nil {
		t.Fatal("oversized page")
	}
	b.Records = b.Records[:MaxBatchRecords]
	b.SmokeExcluded = 1
	if _, e = makeArchive(b); e == nil {
		t.Fatal("smoke plus usage overflow")
	}
	b.Records = []Record{}
	b.SmokeExcluded = MaxBatchRecords
	a, e = makeArchive(b)
	if e != nil {
		t.Fatal(e)
	}
	v, e := Verify(t.Context(), trusted(), trusted().Bucket, a.key, a.digest, a.body)
	if e != nil {
		t.Fatal(e)
	}
	got, e := v.Batch()
	if e != nil || len(got.Records) != 0 || got.SmokeExcluded != MaxBatchRecords {
		t.Fatal("smoke counts", e)
	}
	b.FromCursor = b.ToCursor
	a, e = makeArchive(b)
	if e == nil {
		t.Fatal("idle with smoke accepted")
	}
	b.SmokeExcluded = 0
	a, e = makeArchive(b)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = Verify(t.Context(), trusted(), trusted().Bucket, a.key, a.digest, a.body); e == nil {
		t.Fatal("idle poll as archive")
	}
	b.FromCursor = "c0"
	b.Records = []Record{r}
	b.Records[0].Model = "a"
	b.Records[0].RequestID = strings.Repeat("r", 256)
	for _, cursor := range []string{"", strings.Repeat("c", 4097), "x\r\ny"} {
		b.FromCursor = cursor
		if _, e = makeArchive(b); e == nil {
			t.Fatal("invalid cursor accepted")
		}
	}
}
