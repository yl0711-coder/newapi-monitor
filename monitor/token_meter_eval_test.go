package monitor

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/yl0711-coder/newapi-monitor/internal/metering"
)

func TestTokenMeterEvalCatalog(t *testing.T) {
	m := newTestMonitor(t)
	db := m.storeDB
	if err := seedTokenMeterEvalCases(db); err != nil {
		t.Fatal(err)
	}
	var count int64
	if err := db.Model(&TokenMeterEvalCase{}).Count(&count).Error; err != nil || count != 10 {
		t.Fatal("main-store Eval count", count, err)
	}
	for _, v := range []struct {
		model, protocol, supplier string
		count                     int
	}{{"claude-opus-5", "messages", "", 6}, {"claude-fable-5", "messages", "", 4},
		{"claude-opus-5", "messages", "4sapi.com", 2}, {"claude-opus-5", "messages", "a6api.com", 1},
		{"claude-fable-5", "messages", "a6api.com", 0}, {"claude-opus-5", "messages", "other.example", 0},
		{"claude-opus-5", "responses", "", 0}, {"", "messages", "", 0}, {"other", "messages", "", 0}} {
		rows, err := tokenMeterEvalCases(db, v.model, v.protocol, v.supplier)
		if err != nil || len(rows) != v.count {
			t.Fatal(v, len(rows), err)
		}
		for _, row := range rows {
			if row.Model != v.model || row.EvidenceScope != "self_authored_same_model" {
				t.Fatal("incorrect Eval identity", row.CaseID)
			}
			if v.supplier == "4sapi.com" && row.CaseID != "opus-a-60" && row.CaseID != "opus-b-60" {
				t.Fatal("other provider's case exposed")
			}
		}
	}
}

// Independently pin the original archive's manifest before reading the three
// self-authored request bodies and ten raw responses from it. Never log bodies.
func TestTokenMeterEvalRestrictedArchive(t *testing.T) {
	root := os.Getenv("TOKEN_METER_ARCHIVE")
	if root == "" {
		t.Skip("set TOKEN_METER_ARCHIVE to replay the original self-authored tests")
	}
	hash := func(b []byte) string {
		sum := sha256.Sum256(b)
		return hex.EncodeToString(sum[:])
	}
	manifest, err := os.ReadFile(filepath.Join(root, "SHA256SUMS.txt"))
	if err != nil || hash(manifest) != "883f288e2044fbea8c25bf76b3a7ca47f539ab2b8f3f4dc619b80af7a10b4a75" {
		t.Fatal("unexpected restricted archive manifest")
	}
	checksums := map[string]string{}
	for _, line := range strings.Split(string(manifest), "\n") {
		digest, name, ok := strings.Cut(strings.TrimSuffix(line, "\r"), "  ")
		if ok {
			checksums[name] = digest
		}
	}
	read := func(name string) []byte {
		t.Helper()
		file := "模拟测试/" + name
		b, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(file)))
		if err != nil || hash(b) != checksums[file] {
			t.Fatal("test artifact absent or digest mismatch")
		}
		return b
	}
	const opusA = "4sapi-test-A-request-2026-10-10.json"
	const opusB = "4sapi-test-B-request-2026-10-10.json"
	const fable = "Claude-Fable-5-Token复测-请求-2026-10-12.json"
	type run struct{ id, request, response string }
	runs := []run{{"opus-a-60", opusA, "4sapi-test-A-response-2026-10-10.json"}, {"opus-b-60", opusB, "4sapi-test-B-response-2026-10-10.sse.txt"}}
	for _, ch := range []string{"118", "119", "163", "169"} {
		runs = append(runs, run{"opus-a-" + ch, opusA, "Zmxt_dev-LQA-MQM-同组渠道复测-" + ch + "-原始响应-2026-10-10.json"})
	}
	for _, ch := range []string{"119-1", "119-2", "163-1", "163-2"} {
		runs = append(runs, run{"fable-" + ch, fable, "Claude-Fable-5-Token复测-" + ch + "-响应-2026-10-12.sse.txt"})
	}
	var catalog []tokenMeterEvalEvidence
	if err := json.Unmarshal(tokenMeterEvalArchive, &catalog); err != nil || len(catalog) != len(runs) {
		t.Fatal("invalid fixed Eval projection set", err)
	}
	index := map[string]tokenMeterEvalEvidence{}
	for _, r := range catalog {
		index[r.CaseID] = r
	}
	for _, run := range runs {
		got, err := metering.ReplayFixedEval(read(run.request), read(run.response))
		want := index[run.id]
		if err != nil || !reflect.DeepEqual(got, want.FixedEval) {
			t.Fatal(run.id, "raw archive disagrees with stored projection", err)
		}
		start := "nonstream"
		if got.Start != nil && got.Start.TotalInput != nil {
			start = fmt.Sprint(*got.Start.TotalInput)
		}
		t.Logf("%s start=%s final=%d fresh=%d read=%d write=%d output=%d messages=%d/%d/%d", run.id, start, *got.Final.TotalInput, *got.Final.UncachedInput, *got.Final.CacheRead, *got.Final.CacheWrite, *got.Final.Output, got.Starts, got.Deltas, got.Stops)
	}
}
