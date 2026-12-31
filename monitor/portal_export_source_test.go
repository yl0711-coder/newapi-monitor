package monitor

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/exportcenter"
)

func exportSourceFixture(t *testing.T) (*Monitor, portalExportSpec, exportcenter.Task) {
	t.Helper()
	m, _, _ := portalHKFixture(t)
	m.prodDB = newUsageLogsFakeProd(t)
	now := time.Now()
	day := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, usageCST).Unix()
	if now.Unix() < day {
		day -= 86400
	}
	start := day - 86400
	tx, err := m.prodDB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for i := range 7000 { // several records in the same second, two members, one stranger
		at, user := start+int64(i/3)*37, 31+i%3
		if _, err := tx.Exec("INSERT INTO logs (id,user_id,created_at,type,content,username,token_name,model_name,quota,prompt_tokens,completion_tokens,use_time,is_stream,channel_id,token_id,`group`,ip,request_id,other) VALUES (?,?,?,?,'',?,'key','m',?,10,2,1,0,7,1,'g','',?,'{}')",
			i+1, user, at, []int{2, 2, 5, 6}[i%4], fmt.Sprintf("u%d", user), i, fmt.Sprintf("r%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	for _, id := range []int64{31, 32} {
		if err := m.storeDB.Create(&TrackedUser{UserID: id, Username: fmt.Sprintf("u%d", id), GroupID: 1}).Error; err != nil {
			t.Fatal(err)
		}
	}
	spec := portalExportSpec{Start: start, MainIDs: []int64{31, 32}, HKIDs: []int64{7, 8},
		Main: &portalExportClaim{GID: 1, FromTs: start, ToTs: day + 86400, StartCursor: 6900},
		HK:   &portalExportClaim{GID: 1, FromTs: start, ToTs: day + 86400, StartCursor: 6, Total: 1}}
	raw, _ := json.Marshal(spec)
	return m, spec, exportcenter.Task{ID: "t", GroupID: 1, Spec: raw, Parts: portalExportDays("使用日志", start, day+86400)}
}

func readExportPart(t *testing.T, s portalExportSource, task exportcenter.Task) (string, int64, int64) {
	t.Helper()
	var out bytes.Buffer
	var rows, amount int64
	for step := 0; ; step++ {
		p, err := s.Read(t.Context(), task)
		if err != nil || step > 50 {
			t.Fatal(step, err)
		}
		out.Write(p.CSV)
		rows, amount, task.Cursor = rows+p.Rows, amount+p.Amount, p.Next
		if p.Done {
			return out.String(), rows, amount
		}
	}
}

func TestPortalExportSourceMatchesTheDirectExport(t *testing.T) {
	m, spec, task := exportSourceFixture(t)
	s := portalExportSource{m}
	if err := s.Authorize(t.Context(), task); err != nil {
		t.Fatal(err)
	}
	var got [][]string
	for part := range task.Parts {
		task.Part, task.Cursor = part, nil
		text, rows, amount := readExportPart(t, s, task)
		if err := s.Verify(t.Context(), task, rows, amount); err != nil {
			t.Fatal(err)
		}
		if err := s.Verify(t.Context(), task, rows, amount+1); !errors.Is(err, exportcenter.ErrMismatch) {
			t.Fatal("a wrong amount passed", err)
		}
		if !strings.HasPrefix(text, "\xEF\xBB\xBF") || strings.Count(text, "\xEF\xBB\xBF") != 1 {
			t.Fatal("each file needs one byte order mark")
		}
		list, err := csv.NewReader(strings.NewReader(text[3:])).ReadAll()
		if err != nil {
			t.Fatal(err)
		}
		got = append(list[1:], got...) // newest day first, as in the direct export
	}
	spec.Main.StartCursor++ // the direct export takes the bound exclusively
	spec.Main.MainTotal = 1
	var direct bytes.Buffer
	members, _ := m.portalHKMembers(t.Context(), 1)
	if _, err := writePortalDomainCSV(t.Context(), &portalExportLimitedWriter{dst: &direct, max: 1 << 30},
		[]*portalLogSource{m.portalMainSource(*spec.Main, spec.MainIDs), m.portalHKSource(*spec.HK, members, logPageCursor{})}); err != nil {
		t.Fatal(err)
	}
	want, err := csv.NewReader(strings.NewReader(direct.String()[3:])).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) < 4600 || len(got) != len(want)-1 {
		t.Fatal(len(got), len(want)-1)
	}
	for i := range got {
		if !slices.Equal(got[i], want[i+1]) {
			t.Fatalf("row %d\n%v\n%v", i, got[i], want[i+1])
		}
	}
	if strings.Contains(direct.String(), "u33") || strings.Contains(direct.String(), "stranger") {
		t.Fatal("another customer's records were exported")
	}
}

func TestPortalExportSourceStopsWhenAMemberLeaves(t *testing.T) {
	m, _, task := exportSourceFixture(t)
	s := portalExportSource{m}
	if err := m.storeDB.Model(&HKTrackedUser{}).Where("user_id=8").Update("group_id", 2).Error; err != nil {
		t.Fatal(err)
	}
	if err := s.Authorize(t.Context(), task); !errors.Is(err, exportcenter.ErrRevoked) {
		t.Fatal(err)
	}
}

func TestPortalSourceSlow(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	if !portalSourceSlow(ctx, fmt.Errorf("x: %w", context.DeadlineExceeded)) || portalSourceSlow(ctx, errors.New("refused")) {
		t.Fatal("wrong classification")
	}
	cancel()
	if portalSourceSlow(ctx, context.DeadlineExceeded) {
		t.Fatal("a stopped task is not a slow source")
	}
}

// A chunk can fill up in the middle of a read that also finished its window.
// The rest of that read belongs to the next chunk.
func TestPortalExportSourceKeepsTheRestOfAFinishedWindow(t *testing.T) {
	for _, total := range []int{4999, 5000, 5001, 5140, 7300, 10400} {
		m, spec, task := exportSourceFixture(t)
		if _, err := m.prodDB.Exec("DELETE FROM logs"); err != nil {
			t.Fatal(err)
		}
		tx, err := m.prodDB.Begin()
		if err != nil {
			t.Fatal(err)
		}
		for i := range total {
			at := spec.Start + int64(i)*86400/int64(total)
			if _, err := tx.Exec("INSERT INTO logs (id,user_id,created_at,type,content,username,token_name,model_name,quota,prompt_tokens,completion_tokens,use_time,is_stream,channel_id,token_id,`group`,ip,request_id,other) VALUES (?,31,?,2,'','u31','key','m',?,10,2,1,0,7,1,'g','',?,'{}')",
				i+1, at, i, fmt.Sprintf("r%d", i)); err != nil {
				t.Fatal(err)
			}
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		spec.HK, spec.HKIDs, spec.Main.StartCursor = nil, nil, int64(total)
		task.Spec, _ = json.Marshal(spec)
		s := portalExportSource{m}
		_, rows, amount := readExportPart(t, s, task)
		if err := s.Verify(t.Context(), task, rows, amount); err != nil {
			t.Errorf("%d records: %v", total, err)
		}
	}
}
