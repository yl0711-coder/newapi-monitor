package metering

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"io/fs"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
)

type archivedRow struct {
	ID      int64           `json:"log_id"`
	RID     string          `json:"request_id"`
	At      int64           `json:"created_at"`
	Date    string          `json:"beijing"`
	Channel int64           `json:"channel_id"`
	Model   string          `json:"model"`
	Group   string          `json:"group"`
	Stream  bool            `json:"is_stream"`
	Prompt  json.RawMessage `json:"input_tokens"`
	Output  json.RawMessage `json:"output_tokens"`
	Other   json.RawMessage `json:"other"`
	Quota   int64           `json:"quota"`
}
type archivedEdge struct {
	At       string          `json:"@timestamp"`
	RID      string          `json:"oneapi_request_id"`
	Length   json.RawMessage `json:"request_length"`
	Path     string          `json:"uri"`
	Status   string          `json:"status"`
	Method   string          `json:"request_method"`
	Time     json.RawMessage `json:"request_time"`
	Upstream json.RawMessage `json:"upstream_status"`
}
type archiveObservation struct {
	row   archivedRow
	edge  archivedEdge
	size  int64
	total int64
	s     Snapshot
}

func archiveJSON(t *testing.T, name string, into any) {
	t.Helper()
	f, err := os.Open(name)
	if err != nil {
		t.Fatal("archive input not found")
	}
	defer f.Close()
	if json.NewDecoder(f).Decode(into) != nil {
		t.Fatal("invalid archived input")
	}
}
func archiveHashes(t *testing.T, root string) int {
	t.Helper()
	f, e := os.Open(filepath.Join(root, "SHA256SUMS.txt"))
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	n := 0
	scan := bufio.NewScanner(f)
	for scan.Scan() {
		parts := strings.SplitN(scan.Text(), "  ", 2)
		if len(parts) != 2 || !filepath.IsLocal(filepath.FromSlash(parts[1])) {
			t.Fatal("invalid manifest record")
		}
		item, e := os.Open(filepath.Join(root, filepath.FromSlash(parts[1])))
		if e != nil {
			t.Fatal("missing archived item")
		}
		h := sha256.New()
		_, e = io.Copy(h, item)
		closeErr := item.Close()
		if e != nil || closeErr != nil || hex.EncodeToString(h.Sum(nil)) != parts[0] {
			t.Fatal("archive checksum failed")
		}
		n++
	}
	if scan.Err() != nil || n != 63 {
		t.Fatal("incomplete archive manifest")
	}
	return n
}
func lengthPassed(a, b, tol int64) bool { return max(a, b)-min(a, b) <= tol }
func ceilRat(v *big.Rat) int64 {
	q, r := new(big.Int), new(big.Int)
	q.QuoRem(v.Num(), v.Denom(), r)
	if r.Sign() > 0 {
		q.Add(q, big.NewInt(1))
	}
	return q.Int64()
}

type archiveSubset struct {
	Count  int   `json:"count"`
	Actual int64 `json:"actual_quota"`
	Low    int64 `json:"conditional_low_quota"`
	High   int64 `json:"conditional_high_quota"`
}

func (s *archiveSubset) add(t *testing.T, row archiveObservation, high, med int64) {
	t.Helper()
	l, why := Quote(row.s, &high)
	if l == nil {
		t.Fatalf("missing price for archive reference: %s", why)
	}
	h, why := Quote(row.s, &med)
	if h == nil {
		t.Fatalf("missing price for archive reference: %s", why)
	}
	s.Count++
	s.Actual += row.row.Quota
	s.Low += max(0, row.row.Quota-*l)
	s.High += max(0, row.row.Quota-*h)
}
func TestRestrictedArchiveReplay(t *testing.T) {
	root := os.Getenv("TOKEN_METER_ARCHIVE")
	if root == "" {
		t.Skip("set TOKEN_METER_ARCHIVE to the original restricted archive")
	}
	hashes := archiveHashes(t, root)
	files := map[string]string{}
	if err := filepath.WalkDir(root, func(p string, d fs.DirEntry, e error) error {
		if e == nil && !d.IsDir() {
			files[d.Name()] = p
		}
		return e
	}); err != nil {
		t.Fatal(err)
	}
	var audit struct {
		A6      archivedRow `json:"a6_paired_line_item"`
		Summary struct {
			Unit int64 `json:"quota_per_usd_credit"`
		} `json:"summary"`
	}
	for name, p := range files {
		if strings.Contains(name, "异常与损失核算") && strings.HasSuffix(name, ".json") {
			archiveJSON(t, p, &audit)
		}
	}
	if audit.A6.ID == 0 || audit.Summary.Unit != 500000 {
		t.Fatal("missing historical scope or unit")
	}
	var edges = map[string]archivedEdge{}
	ambiguous := map[string]bool{}
	for name, p := range files {
		if strings.HasSuffix(name, "nginx-candidates.json") {
			var f struct{ Rows []archivedEdge }
			archiveJSON(t, p, &f)
			for _, e := range f.Rows {
				if old, ok := edges[e.RID]; ok {
					a, _ := json.Marshal(old)
					b, _ := json.Marshal(e)
					if string(a) != string(b) {
						ambiguous[e.RID] = true
					}
				}
				edges[e.RID] = e
			}
		}
	}
	for k := range ambiguous {
		delete(edges, k)
	}
	var candidates, controls, fableControls []archiveObservation
	var fable archiveObservation
	unknownSem := 0
	for _, name := range []string{"history.json", "controls.json"} {
		var f struct{ Rows []archivedRow }
		archiveJSON(t, files[name], &f)
		for _, r := range f.Rows {
			e, ok := edges[r.RID]
			if !ok || e.Path != "/v1/messages" || e.Status != "200" {
				continue
			}
			size := Number(e.Length, true, true).Int64()
			if size == nil || *size <= 0 {
				continue
			}
			s := Normalize(r.Prompt, r.Output, r.Other)
			total := s.Total
			// The archived study counted some text controls with no explicit
			// semantic. Its control definition is replayed separately from live
			// eligibility. All such Opus controls report zero cache reads.
			if total == nil && name == "controls.json" && s.Semantic == "" && s.Read != nil && *s.Read == 0 && s.Write == nil {
				total = Number(r.Prompt, true, true).Int64()
				if r.Model == "claude-opus-5" {
					unknownSem++
				}
			}
			if total == nil {
				continue
			}
			a := archiveObservation{r, e, *size, *total, s}
			if name == "controls.json" {
				switch r.Model {
				case "claude-opus-5":
					controls = append(controls, a)
				case audit.A6.Model:
					fableControls = append(fableControls, a)
				}
				continue
			}
			if r.ID == audit.A6.ID {
				fable = a
			}
			// Incident-specific cohort filter. No such channel/date restriction is
			// used by the online evaluator.
			if r.Channel == 60 && r.Model == "claude-opus-5" && r.Date >= "2026-10-08" && r.Date < "2026-10-11" && *total >= 20000 && *total*2 >= 5*(*size) {
				candidates = append(candidates, a)
			}
		}
	}
	if len(candidates) != 548 || len(controls) != 878 || unknownSem != 237 || fable.row.ID == 0 {
		t.Fatalf("unexpected archive populations: %d %d %d", len(candidates), len(controls), unknownSem)
	}
	var density []*big.Rat
	for _, v := range controls {
		density = append(density, big.NewRat(v.total, v.size))
	}
	sort.Slice(density, func(i, j int) bool { return density[i].Cmp(density[j]) < 0 })
	type stage struct {
		Matched int `json:"matched"`
		Three   int `json:"at_least_three"`
		Two     int `json:"at_least_two_channels"`
	}
	tolerances := map[int64]int{}
	stages := map[int64]stage{}
	var current, historical, separate archiveSubset
	seen := map[int64]bool{}
	for _, r := range candidates {
		if seen[r.row.ID] {
			t.Fatal("duplicate consumption identity")
		}
		seen[r.row.ID] = true
		q, why := Quote(r.s, nil)
		if q == nil || *q != r.row.Quota {
			t.Fatalf("historical static price mismatch (%s)", why)
		}
		var same []int64
		for _, tol := range []int64{0, 16, 64} {
			var hits int
			for _, c := range controls {
				if c.row.Group == r.row.Group && c.row.Stream == r.row.Stream && c.row.At >= r.row.At-3600 && c.row.At <= r.row.At+3600 && lengthPassed(c.size, r.size, tol) {
					hits++
					if tol == 64 {
						same = append(same, c.total)
					}
				}
			}
			if hits > 0 {
				tolerances[tol]++
			}
		}
		for _, forward := range []int64{0, 300, 600, 3600} {
			count := 0
			upper := int64(0)
			ch := map[int64]bool{}
			for _, c := range controls {
				if c.row.Group != r.row.Group || c.row.Stream != r.row.Stream || c.row.At < r.row.At-3600 || c.row.At > r.row.At+forward || !lengthPassed(c.size, r.size, 64) {
					continue
				}
				count++
				upper = max(upper, c.total)
				ch[c.row.Channel] = true
			}
			st := stages[forward]
			if count > 0 {
				st.Matched++
				if r.total < 5*upper {
					t.Fatal("archived controls do not reproduce the deviation")
				}
			}
			if count >= 3 {
				st.Three++
			}
			if len(ch) >= 2 {
				st.Two++
			}
			stages[forward] = st
		}
		if len(same) > 0 {
			slices.Sort(same)
			lo, hi := same[(len(same)-1)/2], same[len(same)/2]
			current.add(t, r, same[len(same)-1], hi-(hi-lo)/2)
		} else {
			historical.add(t, r, ceilRat(new(big.Rat).Mul(rat(r.size), density[len(density)-1])), ceilRat(new(big.Rat).Mul(rat(r.size), density[len(density)/2])))
		}
	}
	var same []int64
	for _, c := range fableControls {
		if c.size == fable.size && c.row.At >= fable.row.At-3600 && c.row.At <= fable.row.At+3600 {
			same = append(same, c.total)
		}
	}
	slices.Sort(same)
	if !slices.Equal(same, []int64{10952, 10952, 10952, 13752}) {
		t.Fatal("Fable retrospective controls mismatch")
	}
	separate.add(t, fable, same[3], same[1])
	actual := current.Actual + historical.Actual + separate.Actual
	low := current.Low + historical.Low + separate.Low
	high := current.High + historical.High + separate.High
	if tolerances[0] != 132 || tolerances[16] != 461 || tolerances[64] != 504 || stages[0].Matched != 458 || stages[300].Matched != 491 || stages[600].Matched != 503 || stages[3600].Matched != 504 || actual != 143235982 || low != 128258965 || high != 129350675 {
		t.Fatalf("archive row/amount reconciliation mismatch: tol=%v stages=%v actual=%d low=%d high=%d", tolerances, stages, actual, low, high)
	}
	strictLive := map[int64]int{}
	for _, forward := range []int64{0, 300, 600, 3600} {
		// Pass only observations arrived by this stage. Unknown encoding,
		// ownership and transform versions remain unknown in the actual rules.
		for _, r := range candidates {
			b := archiveSample(r)
			var peers []Sample
			for _, c := range controls {
				if c.row.At >= r.row.At-3600 && c.row.At <= r.row.At+forward {
					peers = append(peers, archiveSample(c))
				}
			}
			a := Evaluate(b, peers, RuleConfig{AsOf: r.row.At + forward, ForwardSeconds: forward})
			if a.Reference.Count > 0 {
				strictLive[forward]++
			}
		}
	}
	streamCounts := map[string]int64{}
	for _, v := range []struct {
		label, marker string
		value         int64
	}{{"opus_b", "4sapi-test-B-response", 171512}, {"fable_119_1", "复测-119-1-响应", 12002}, {"fable_163_1", "复测-163-1-响应", 15607}, {"fable_119_2", "复测-119-2-响应", 12002}, {"fable_163_2", "复测-163-2-响应", 22703}} {
		for name, p := range files {
			if strings.Contains(name, v.marker) && strings.HasSuffix(name, ".sse.txt") {
				f, e := os.Open(p)
				if e != nil {
					t.Fatal(e)
				}
				stream := ReadAnthropicSSE(f)
				f.Close()
				if stream.Error != "" || stream.Final == nil || stream.Final.Total == nil || *stream.Final.Total != v.value {
					t.Fatalf("%s stream failed: %s", v.label, stream.Error)
				}
				if v.label == "opus_b" && (stream.Start.Total == nil || *stream.Start.Total != 11694 || stream.Stops != 1 || stream.Deltas != 1 || stream.Starts != 1) {
					t.Fatal("Opus B start/final markers mismatch")
				}
				if v.label == "fable_163_2" && stream.Final.Fields["kiro_excluded_input_tokens"].Value != "-1471" {
					t.Fatal("missing signed extension")
				}
				streamCounts[v.label] = *stream.Final.Total
			}
		}
	}
	if len(streamCounts) != 5 {
		t.Fatal("archive stream inputs incomplete")
	}
	var response struct {
		Usage json.RawMessage `json:"usage"`
	}
	archiveJSON(t, files["4sapi-test-A-response-2026-10-10.json"], &response)
	fields := make(map[string]Field)
	if !overlayUsage(fields, response.Usage) || fields["input_tokens"].Value != "168707" {
		t.Fatal("non-stream Opus A input mismatch")
	}
	loo := map[int64]int{}
	for _, forward := range []int64{0, 600} {
		for _, r := range controls {
			high := int64(0)
			for _, p := range controls {
				if r.row.Channel != p.row.Channel && r.row.Group == p.row.Group && r.row.Stream == p.row.Stream && p.row.At >= r.row.At-3600 && p.row.At <= r.row.At+forward && lengthPassed(p.size, r.size, 64) {
					high = max(high, p.total)
				}
			}
			if high > 0 {
				loo[forward]++
				if r.total > 5*high {
					t.Fatal("leave-one-channel-out reference exceeds archived deviation")
				}
			}
		}
	}
	if loo[0] != 672 || loo[600] != 771 {
		t.Fatalf("leave-one-channel-out populations: %v", loo)
	}
	project := map[string]any{"verified_manifest_files": hashes, "consumptions": len(candidates) + 1, "static_formula_exact": len(seen), "control_count": len(controls), "archive_controls_without_explicit_semantics": unknownSem, "length_tolerance_bytes": tolerances, "forward_seconds": stages, "live_strict_references_by_forward_seconds": strictLive, "cohort": current, "historical_density": historical, "single_retrospective": separate, "quota_per_usd_site_credit": audit.Summary.Unit, "actual_quota": actual, "conditional_low_quota": low, "conditional_high_quota": high, "opus_b_start_input": 11694, "stream_final_input": streamCounts, "loss_method": "archive retrospective mixed assumptions, not confirmed charges"}
	project["opus_a_nonstream_input"] = 168707
	project["leave_one_channel_out_comparable"] = loo
	project["leave_one_channel_out_above_5x"] = 0
	out, e := json.MarshalIndent(project, "", "  ")
	if e != nil {
		t.Fatal(e)
	}
	if dir := os.Getenv("TOKEN_METER_EVIDENCE"); dir != "" {
		if e = os.WriteFile(filepath.Join(dir, "archive-replay.json"), append(out, '\n'), 0600); e != nil {
			t.Fatal(e)
		}
	}
	t.Logf("verified %d manifests, %d unique static charges, exposure %d site quota, conditional estimate %d..%d", hashes, len(seen), actual, low, high)
}
func archiveSample(r archiveObservation) Sample {
	return Sample{SourceEpoch: "archive", LogID: r.row.ID, CreatedAt: r.row.At, ArrivedAt: r.row.At, UserID: 1, ChannelID: r.row.Channel, Model: r.row.Model, Group: r.row.Group, Path: r.edge.Path, Stream: &r.row.Stream, RequestBytes: &r.size, Quota: &r.row.Quota, Snapshot: r.s}
}
