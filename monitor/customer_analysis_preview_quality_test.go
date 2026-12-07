package monitor

// Test-only, bounded importer of the authorized daily immutable-backup extracts.
// This is not production ingestion and never changes a live source or baseline.
import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const analysisQualityBaseSet = "20261126-054001.002739954"
const analysisQualityBaseSHA = "da441beabf1df981e8fd8bd6d80f7fba8ea1dd5a344816016df68bb2253c5483"
const analysisQualityOldSet = "20261125-075627.914657677"
const analysisQualityOldSHA = "95c44db677c04855da983ad7e9d8fe9bffc0eff8808a98b6991c76ef7680b849"

type analysisQualityFixture struct {
	Meta struct {
		Unit      int    `json:"unit"`
		SourceSet string `json:"source_set"`
		SourceSHA string `json:"source_main_sha256"`
		BaseSet   string `json:"base_set"`
		BaseSHA   string `json:"base_main_sha256"`
		From      int64  `json:"minute_from"`
		To        int64  `json:"minute_to"`
		Date      string `json:"date"`
		SQLCount  int    `json:"sql_count"`
	} `json:"meta"`
	Tables map[string]struct {
		Columns []string `json:"columns"`
		Rows    [][]any  `json:"rows"`
	} `json:"tables"`
}

func readAnalysisQualitySupplement(path string) (analysisQualityFixture, error) {
	var out analysisQualityFixture
	f, err := os.Open(path)
	if err != nil {
		return out, err
	}
	defer f.Close()
	var e struct {
		SHA   string `json:"sha256"`
		Bytes int    `json:"uncompressed_bytes"`
		Gzip  string `json:"gzip_base64"`
	}
	if err = json.NewDecoder(io.LimitReader(f, 18<<20)).Decode(&e); err != nil {
		return out, err
	}
	if e.Bytes <= 0 || e.Bytes > 64<<20 {
		return out, fmt.Errorf("quality supplement size")
	}
	b, err := base64.StdEncoding.DecodeString(e.Gzip)
	if err != nil || len(b) > 12<<20 {
		return out, fmt.Errorf("quality supplement compression")
	}
	z, err := gzip.NewReader(bytes.NewReader(b))
	if err != nil {
		return out, err
	}
	raw, err := io.ReadAll(io.LimitReader(z, (64<<20)+1))
	_ = z.Close()
	if err != nil || len(raw) != e.Bytes {
		return out, fmt.Errorf("quality supplement length")
	}
	h := sha256.Sum256(raw)
	if hex.EncodeToString(h[:]) != e.SHA {
		return out, fmt.Errorf("quality supplement checksum")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if err = d.Decode(&out); err != nil {
		return out, err
	}
	return out, validateAnalysisQualitySupplement(out)
}

func validateAnalysisQualitySupplement(f analysisQualityFixture) error {
	m := f.Meta
	if m.Unit < 0 || m.Unit > 6 || m.SQLCount != 6 || m.BaseSet != analysisQualityBaseSet || m.BaseSHA != analysisQualityBaseSHA {
		return fmt.Errorf("quality supplement origin")
	}
	day := time.Date(2026, 11, 18+m.Unit, 0, 0, 0, 0, usageCST)
	from := day.Unix()
	if m.Unit == 0 {
		from += 15 * 3600
	}
	if m.From != from || m.To != day.AddDate(0, 0, 1).Unix() || m.Date != day.Format("2006-01-02") {
		return fmt.Errorf("quality supplement bounds")
	}
	wantSet, wantSHA := analysisQualityBaseSet, analysisQualityBaseSHA
	if m.Unit <= 1 {
		wantSet, wantSHA = analysisQualityOldSet, analysisQualityOldSHA
	}
	if m.SourceSet != wantSet || m.SourceSHA != wantSHA {
		return fmt.Errorf("quality supplement source")
	}
	common := "bucket_ts channel_id model_name grp traffic_class_version success anomaly failed tokens quota refund_quota ttft_500 ttft_1k ttft_2k ttft_5k ttft_10k ttft_inf ttft_observed ttft_over_3s ttft_max_ms ttft_semantics_version"
	if len(f.Tables) != 2 {
		return fmt.Errorf("quality supplement table count")
	}
	for _, name := range []string{"metric_samples", "capacity_user_minute_samples"} {
		data, ok := f.Tables[name]
		cols := common
		if name == "capacity_user_minute_samples" {
			cols = "user_id " + cols
		}
		if !ok || strings.Join(data.Columns, " ") != cols || len(data.Rows) == 0 || len(data.Rows) > 150000 {
			return fmt.Errorf("quality supplement schema")
		}
		for _, row := range data.Rows {
			if len(row) != len(data.Columns) {
				return fmt.Errorf("quality supplement row shape")
			}
			for i, col := range data.Columns {
				if col == "model_name" || col == "grp" {
					if _, ok := row[i].(string); !ok {
						return fmt.Errorf("quality supplement text type")
					}
					continue
				}
				n, ok := row[i].(json.Number)
				if !ok {
					return fmt.Errorf("quality supplement numeric type")
				}
				v, e := n.Int64()
				if e != nil {
					return e
				}
				if col == "bucket_ts" && (v < m.From || v >= m.To || v%60 != 0) {
					return fmt.Errorf("quality supplement timestamp")
				}
			}
		}
	}
	return nil
}

func insertAnalysisQualitySupplement(tx *sql.Tx, f analysisQualityFixture) error {
	if e := validateAnalysisQualitySupplement(f); e != nil {
		return e
	}
	for _, name := range []string{"metric_samples", "capacity_user_minute_samples"} {
		data := f.Tables[name]
		marks := strings.TrimSuffix(strings.Repeat("?,", len(data.Columns)), ",")
		stmt, e := tx.Prepare("INSERT INTO " + name + " (" + strings.Join(data.Columns, ",") + ") VALUES (" + marks + ")")
		if e != nil {
			return e
		}
		for _, row := range data.Rows {
			args := append([]any(nil), row...)
			for i, v := range args {
				if n, ok := v.(json.Number); ok {
					args[i], e = n.Int64()
					if e != nil {
						_ = stmt.Close()
						return e
					}
				}
			}
			if _, e = stmt.Exec(args...); e != nil {
				_ = stmt.Close()
				return e
			}
		}
		if e = stmt.Close(); e != nil {
			return e
		}
	}
	return nil
}

func loadAnalysisPreviewQualityWeek(t *testing.T, m *Monitor, base analysisPreviewMeta) analysisPreviewMeta {
	t.Helper()
	dir := os.Getenv("NEXUS_CA_PREVIEW_QUALITY_DIR")
	if dir == "" {
		return base
	}
	if base.SourceSet != analysisQualityBaseSet || base.SourceSHA["main"] != analysisQualityBaseSHA || base.MinuteFrom != time.Date(2026, 11, 25, 0, 0, 0, 0, usageCST).Unix() {
		t.Fatal("quality week base mismatch")
	}
	db, e := m.storeDB.DB()
	if e != nil {
		t.Fatal(e)
	}
	tx, e := db.Begin()
	if e != nil {
		t.Fatal(e)
	}
	defer func() { _ = tx.Rollback() }()
	next := time.Date(2026, 11, 18, 15, 0, 0, 0, usageCST).Unix()
	first := next
	for unit := 0; unit <= 6; unit++ {
		f, e := readAnalysisQualitySupplement(filepath.Join(dir, fmt.Sprintf("quality-%d.json", 18+unit)))
		if e != nil {
			t.Fatalf("quality unit %d: %v", unit, e)
		}
		if f.Meta.Unit != unit || f.Meta.From != next {
			t.Fatal("quality supplement gap/overlap")
		}
		if e = insertAnalysisQualitySupplement(tx, f); e != nil {
			t.Fatal(e)
		}
		next = f.Meta.To
	}
	if next != base.MinuteFrom {
		t.Fatal("quality supplement does not join base")
	}
	// All adjacent segments have individual immutable-backup proofs. Only this
	// runtime copy may adopt their union; the input base and sources stay intact.
	if _, e = tx.Exec("UPDATE metric_finalize_states SET coverage_from_ts=?,next_ts=?,ttft_coverage_from_ts=?,ttft_coverage_through_ts=? WHERE id=1", first, base.MinuteTo, first, base.MinuteTo); e != nil {
		t.Fatal(e)
	}
	if e = tx.Commit(); e != nil {
		t.Fatal(e)
	}
	base.MinuteFrom = first
	return base
}

func syntheticAnalysisQualitySupplement(t *testing.T) analysisQualityFixture {
	t.Helper()
	f := analysisQualityFixture{}
	f.Meta.Unit, f.Meta.SQLCount = 0, 6
	f.Meta.SourceSet, f.Meta.SourceSHA = analysisQualityOldSet, analysisQualityOldSHA
	f.Meta.BaseSet, f.Meta.BaseSHA = analysisQualityBaseSet, analysisQualityBaseSHA
	f.Meta.From = time.Date(2026, 11, 18, 15, 0, 0, 0, usageCST).Unix()
	f.Meta.To = time.Date(2026, 11, 19, 0, 0, 0, 0, usageCST).Unix()
	f.Meta.Date = "2026-11-18"
	// Generate the same exact schema using tiny synthetic rows only.
	raw := fmt.Sprintf(`{"metric_samples":{"columns":["bucket_ts","channel_id","model_name","grp","traffic_class_version","success","anomaly","failed","tokens","quota","refund_quota","ttft_500","ttft_1k","ttft_2k","ttft_5k","ttft_10k","ttft_inf","ttft_observed","ttft_over_3s","ttft_max_ms","ttft_semantics_version"],"rows":[[%d,1,"test","test",7,1,0,0,100,500,0,0,0,0,0,0,0,0,0,0,2]]},"capacity_user_minute_samples":{"columns":["user_id","bucket_ts","channel_id","model_name","grp","traffic_class_version","success","anomaly","failed","tokens","quota","refund_quota","ttft_500","ttft_1k","ttft_2k","ttft_5k","ttft_10k","ttft_inf","ttft_observed","ttft_over_3s","ttft_max_ms","ttft_semantics_version"],"rows":[[1,%d,1,"test","test",7,1,0,0,100,500,0,0,0,0,0,0,0,0,0,0,2]]}}`, f.Meta.From, f.Meta.From)
	d := json.NewDecoder(strings.NewReader(raw))
	d.UseNumber()
	if e := d.Decode(&f.Tables); e != nil {
		t.Fatal(e)
	}
	return f
}

func TestCustomerAnalysisQualitySupplementRejectsWrongSourceOrRange(t *testing.T) {
	if e := validateAnalysisQualitySupplement(syntheticAnalysisQualitySupplement(t)); e != nil {
		t.Fatal(e)
	}
	for _, tc := range []struct {
		name   string
		mutate func(*analysisQualityFixture)
	}{
		{"wrong base", func(f *analysisQualityFixture) { f.Meta.BaseSHA = "wrong" }},
		{"wrong source", func(f *analysisQualityFixture) { f.Meta.SourceSet = analysisQualityBaseSet }},
		{"wrong day", func(f *analysisQualityFixture) { f.Meta.From-- }},
		{"wrong budget", func(f *analysisQualityFixture) { f.Meta.SQLCount = 7 }},
		{"outside timestamp", func(f *analysisQualityFixture) {
			f.Tables["metric_samples"].Rows[0][0] = json.Number(fmt.Sprint(f.Meta.To))
		}},
		{"wrong text", func(f *analysisQualityFixture) { f.Tables["metric_samples"].Rows[0][2] = json.Number("1") }},
		{"fractional count", func(f *analysisQualityFixture) { f.Tables["metric_samples"].Rows[0][5] = json.Number("1.5") }},
		{"unexpected table", func(f *analysisQualityFixture) { f.Tables["credentials"] = f.Tables["metric_samples"] }},
		{"wrong columns", func(f *analysisQualityFixture) { f.Tables["metric_samples"].Columns[0] = "credential" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := syntheticAnalysisQualitySupplement(t)
			tc.mutate(&f)
			if validateAnalysisQualitySupplement(f) == nil {
				t.Fatal("untrusted quality data accepted")
			}
		})
	}
}

func TestCustomerAnalysisQualitySupplementImportNeverReplacesExistingRows(t *testing.T) {
	m := newAnalysisPreviewMemoryStore(t)
	db, e := m.storeDB.DB()
	if e != nil {
		t.Fatal(e)
	}
	f := syntheticAnalysisQualitySupplement(t)
	tx, e := db.Begin()
	if e != nil {
		t.Fatal(e)
	}
	if e = insertAnalysisQualitySupplement(tx, f); e != nil {
		t.Fatal(e)
	}
	if e = insertAnalysisQualitySupplement(tx, f); e == nil {
		t.Fatal("duplicate imported with replace/upsert")
	}
	if e = tx.Rollback(); e != nil {
		t.Fatal(e)
	}
	var count int64
	if e = m.storeDB.Model(&MetricSample{}).Count(&count).Error; e != nil || count != 0 {
		t.Fatal("failed transaction left rows", count, e)
	}
	tx, e = db.Begin()
	if e != nil {
		t.Fatal(e)
	}
	if e = insertAnalysisQualitySupplement(tx, f); e != nil {
		t.Fatal(e)
	}
	if e = tx.Commit(); e != nil {
		t.Fatal(e)
	}
	if e = m.storeDB.Model(&MetricSample{}).Count(&count).Error; e != nil || count != 1 {
		t.Fatal("metric import", count, e)
	}
	if e = m.storeDB.Model(&CapacityUserMinuteSample{}).Count(&count).Error; e != nil || count != 1 {
		t.Fatal("user import", count, e)
	}
}
