package monitor

import (
	"slices"
	"strings"
	"testing"
)

func TestSplitErrAnomOnlyForErrAnom(t *testing.T) {
	base := logChainScope{FromTs: 1, ToTs: 2, Limit: 50}
	for _, k := range []string{"", anomalyAll, anomalyStream} {
		s := base
		s.Anomaly = k
		if _, _, ok := logChainSplitErrAnom(s, nil); ok {
			t.Errorf("anomaly=%q 不该拆分", k)
		}
	}
	s := base
	s.Anomaly = anomalyErrAnom
	w, _, ok := logChainSplitErrAnom(s, nil)
	if !ok {
		t.Fatal("err_anom 必须拆分")
	}
	if strings.Contains(w, "type = 5") {
		t.Errorf("第二半不该含 type=5，那是第一半的活: %q", w)
	}
}

// TestSplitErrAnomHalvesCoverOriginal 两半合起来必须与原谓词等价。
//
// err_anom 的定义是 type=5 OR anomalyAll。若第二半漏掉某个异常分支，
// 页面会少行，而少的那些正是该看的问题请求。
func TestSplitErrAnomHalvesCoverOriginal(t *testing.T) {
	s := logChainScope{FromTs: 1, ToTs: 2, Limit: 50, Anomaly: anomalyErrAnom}
	second, _, _ := logChainSplitErrAnom(s, nil)
	full := logChainAnomalySQL(anomalyErrAnom)
	// 原谓词去掉 type = 5 分支后，剩下的每一段都必须出现在第二半里。
	for _, frag := range []string{"end_reason", "error_count", "quota"} {
		if strings.Contains(full, frag) && !strings.Contains(second, frag) {
			t.Errorf("第二半缺 %q，err_anom 会漏行", frag)
		}
	}
}

func TestLogChainSplitConsumptionBranchMatchesAnomalyAll(t *testing.T) {
	db := newFakeProdDB(t)
	if _, err := db.Exec("ALTER TABLE logs ADD COLUMN upstream_request_id TEXT"); err != nil {
		t.Fatal(err)
	}
	const target = "fixture-target"
	const stream = `{"stream_status":{"end_reason":"eof","error_count":1}}`
	const text = `{"request_path":"/v1/chat/completions"}`
	for i, r := range []struct {
		ts, kind, completion int
		root, upstream       string
		other, quota         any
	}{
		{100, 2, 8, target, "", nil, 0},      // SQL NULL other, unbilled delivery.
		{101, 2, 8, target, "", "null", nil}, // JSON null root, unknown quota.
		{150, 2, 8, target, "", "{", 0},      // Malformed JSON cannot hide billing facts.
		{150, 2, 8, target, "", stream, nil}, // An independent stream error survives SQL NULL quota.
		{150, 2, 0, target, "", text, nil},   // Unknown quota is distinct from observed zero.
		{150, 2, 8, target, "", `{"billing_source":"subscription"}`, 0},
		{150, 2, 0, target, "", text, 5},
		{150, 5, 0, target, "", stream, 5},    // Belongs to the other UNION arm.
		{151, 2, 0, "another", "", stream, 5}, // Wrong request.
		{200, 2, 0, target, "", stream, 5},    // Exclusive upper bound.
		{99, 2, 0, target, "", stream, 5},
		{149, 2, 0, "another", target, text, 0}, // Selected by upstream ID.
	} {
		if _, err := db.Exec("INSERT INTO logs (id,user_id,created_at,type,completion_tokens,request_id,upstream_request_id,other,quota) VALUES (?,7,?,?,?,?,?,?,?)",
			i+1, r.ts, r.kind, r.completion, r.root, r.upstream, r.other, r.quota); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name   string
		asc    bool
		ts, id int64
		want   []int64
	}{
		{"descending", false, 0, 0, []int64{7, 4, 3, 12, 1}},
		{"descending_cursor", false, 150, 4, []int64{3, 12, 1}},
		{"ascending_cursor", true, 150, 3, []int64{4, 7}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scope := logChainScope{Anomaly: anomalyErrAnom, RequestID: target, FromTs: 100, ToTs: 200, Asc: tc.asc, BeforeTs: tc.ts, BeforeID: tc.id}
			second, secondArgs, ok := logChainSplitErrAnomWithRequestIDColumn(scope, nil, "upstream_request_id")
			if !ok || !strings.Contains(second, "/*!80021 FROM JSON_TABLE(") {
				t.Fatal("expected the version-gated consumption branch")
			}
			scope.Anomaly = anomalyAll
			original, originalArgs := logChainWhereWithRequestIDColumn(scope, nil, "upstream_request_id")
			readIDs := func(where string, args []any) []int64 {
				t.Helper()
				// SQLite ignores the MySQL version comment; execute the exact production predicate.
				rows, err := db.QueryContext(t.Context(), "SELECT id FROM logs WHERE "+where+" "+logChainOrderBySQL(tc.asc), args...)
				if err != nil {
					t.Fatal(err)
				}
				defer rows.Close()
				var ids []int64
				for rows.Next() {
					var id int64
					if err := rows.Scan(&id); err != nil {
						t.Fatal(err)
					}
					ids = append(ids, id)
				}
				if err := rows.Err(); err != nil {
					t.Fatal(err)
				}
				return ids
			}
			actual, reference := readIDs(second, secondArgs), readIDs(original, originalArgs)
			if !slices.Equal(actual, reference) || !slices.Equal(actual, tc.want) {
				t.Fatalf("split=%v anomalyAll=%v want=%v", actual, reference, tc.want)
			}
		})
	}
}
