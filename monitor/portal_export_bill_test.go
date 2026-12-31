package monitor

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/yl0711-coder/newapi-monitor/internal/exportcenter"
)

func billExportFixture(t *testing.T) (portalExportSource, portalExportSpec, exportcenter.Task) {
	t.Helper()
	m, spec, task := exportSourceFixture(t)
	// Every seventh consumption record is a proven all-zero text request.
	if _, err := m.prodDB.Exec("UPDATE logs SET quota=0,prompt_tokens=0,completion_tokens=0,other=? WHERE type=2 AND id%7=0", zeroBillTestMetadata()); err != nil {
		t.Fatal(err)
	}
	if _, err := m.prodDB.Exec("UPDATE logs SET created_at=created_at+43200"); err != nil { // over two days
		t.Fatal(err)
	}
	spec.HK, spec.HKIDs, spec.Bill, spec.Main.LogType = nil, nil, true, 2
	task.Spec, _ = json.Marshal(spec)
	end := spec.Main.ToTs
	task.Parts = append(portalExportDays("账单明细", spec.Start, end), portalBillSummaryName)
	return portalExportSource{m}, spec, task
}

func billCSV(t *testing.T, text string) [][]string {
	t.Helper()
	rows, err := csv.NewReader(strings.NewReader(strings.TrimPrefix(text, "\xEF\xBB\xBF"))).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

// billMicros reads "¥1.234567" without rounding.
func billMicros(t *testing.T, s string) int64 {
	t.Helper()
	n, err := strconv.ParseInt(strings.Replace(strings.TrimPrefix(s, "¥"), ".", "", 1), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestPortalBillExportMatchesTheVerifiedBill(t *testing.T) {
	s, spec, task := billExportFixture(t)
	var notes []json.RawMessage
	task.Notes = func(context.Context) ([]json.RawMessage, error) { return notes, nil }
	var got [][]string
	var rows, hidden, amount int64
	for part := range len(task.Parts) - 1 {
		task.Part, task.Cursor = part, nil
		var out bytes.Buffer
		var dayRows, dayAmount int64
		for {
			p, err := s.Read(t.Context(), task)
			if err != nil {
				t.Fatal(err)
			}
			out.Write(p.CSV)
			if p.Note != nil {
				notes = append(notes, p.Note)
			}
			dayRows, dayAmount, hidden, task.Cursor = dayRows+p.Rows, dayAmount+p.Amount, hidden+p.Hidden, p.Next
			if p.Done {
				break
			}
		}
		if err := s.Verify(t.Context(), task, dayRows, dayAmount); err != nil {
			t.Fatal(err)
		}
		rows, amount = rows+dayRows, amount+dayAmount
		got = append(billCSV(t, out.String())[1:], got...)
	}
	// The same range through the builder of the direct bill download.
	var direct bytes.Buffer
	n, err := portalBuildVerifiedBill(t.Context(), &direct, portalBillBuildPlan{rows, strconv.FormatInt(amount, 10), spec.Main.StartCursor, 1000},
		func(ctx context.Context, cur logPageCursor, limit int) ([]LogRow, error) {
			return s.m.queryGroupLogsForExportCursor(ctx, spec.MainIDs, spec.Start, spec.Main.ToTs, 0, 2, "", "", "", "", "", cur, limit)
		}, func(context.Context) error { return nil }, func(int64) error { return nil })
	if err != nil || n != rows {
		t.Fatal(n, rows, err)
	}
	want := billCSV(t, direct.String())
	if hidden == 0 || int64(len(got)) != rows-hidden || len(got) != len(want)-1 {
		t.Fatal(len(got), rows, hidden, len(want)-1)
	}
	for i := range got {
		if !slices.Equal(got[i], want[i+1]) {
			t.Fatalf("row %d\n%v\n%v", i, got[i], want[i+1])
		}
	}
	// The summary is the details added up.
	task.Part, task.Cursor = len(task.Parts)-1, nil
	p, err := s.Read(t.Context(), task)
	if err != nil || !p.Done || p.Rows != 0 {
		t.Fatal(p, err)
	}
	if err := s.Verify(t.Context(), task, 0, 0); err != nil {
		t.Fatal(err)
	}
	type sum struct{ n, micros int64 }
	details, summary := map[string]sum{}, map[string]sum{}
	var all sum
	for _, r := range got {
		k := strings.Join([]string{r[0][:10], r[1], r[2], r[4]}, "|")
		v := details[k]
		details[k] = sum{v.n + 1, v.micros + billMicros(t, r[13])}
		all = sum{all.n + 1, all.micros + billMicros(t, r[13])}
	}
	list := billCSV(t, string(p.CSV))
	for _, r := range list[1 : len(list)-1] {
		c, _ := strconv.ParseInt(r[4], 10, 64)
		summary[strings.Join(r[:4], "|")] = sum{c, billMicros(t, r[5])}
	}
	last := list[len(list)-1]
	if last[0] != "合计" || last[4] != strconv.FormatInt(all.n, 10) || billMicros(t, last[5]) != all.micros || all.micros != amount*2 {
		t.Fatal(last, all, amount)
	}
	if len(details) < 4 || len(details) != len(summary) {
		t.Fatal(details, summary)
	}
	for k, v := range details {
		if summary[k] != v {
			t.Fatal(k, v, summary[k])
		}
	}
}

func TestPortalBillExportRefusesWhatCannotBeBilled(t *testing.T) {
	for name, set := range map[string]string{"subscription": `other='{"billing_source":"subscription"}'`, "no amount": "quota=NULL"} {
		t.Run(name, func(t *testing.T) {
			s, _, task := billExportFixture(t)
			if _, err := s.m.prodDB.Exec("UPDATE logs SET " + set + " WHERE id=1"); err != nil {
				t.Fatal(err)
			}
			var err error
			for err == nil {
				var p exportcenter.Page
				if p, err = s.Read(t.Context(), task); p.Done {
					break
				}
				task.Cursor = p.Next
			}
			if !errors.Is(err, exportcenter.ErrRefused) || !strings.Contains(err.Error(), "未生成部分账单") {
				t.Fatal(err)
			}
		})
	}
}
