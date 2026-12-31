package monitor

import (
	"bytes"
	"cmp"
	"context"
	"encoding/csv"
	"encoding/json"
	"math/big"
	"slices"
	"strconv"

	"github.com/yl0711-coder/newapi-monitor/internal/exportcenter"
)

const portalBillSummaryName = "账单明细-汇总.csv"

// portalBillLine is what the summary needs of one consumption record.
type portalBillLine struct {
	hidden bool // an all-zero text request, left out of the bill
	key    portalBillKey
}

type portalBillKey struct{ Day, Member, Token, Model string }

type portalBillSum struct {
	portalBillKey
	Rows, Quota int64
}

type portalBillSums map[portalBillKey]*portalBillSum

func (s portalBillSums) merge(x portalBillSum) {
	if s[x.portalBillKey] == nil {
		s[x.portalBillKey] = &portalBillSum{portalBillKey: x.portalBillKey}
	}
	s[x.portalBillKey].Rows += x.Rows
	s[x.portalBillKey].Quota += x.Quota
}

func (s portalBillSums) add(l *portalBillLine, quota int64) {
	if !l.hidden {
		s.merge(portalBillSum{l.key, 1, quota})
	}
}

func (s portalBillSums) lines() []portalBillSum {
	out := make([]portalBillSum, 0, len(s))
	for _, x := range s {
		out = append(out, *x)
	}
	slices.SortFunc(out, func(a, b portalBillSum) int {
		return cmp.Or(cmp.Compare(a.Day, b.Day), cmp.Compare(a.Member, b.Member), cmp.Compare(a.Token, b.Token), cmp.Compare(a.Model, b.Model))
	})
	return out
}

// portalBillLineOf keeps the rules of the direct bill download: one record that
// cannot be billed refuses the whole bill.
func portalBillLineOf(r LogRow) ([]string, *portalBillLine, error) {
	fields, err := portalBillRecord(r)
	if err != nil {
		return nil, nil, exportcenter.Refuse(err.Error())
	}
	return fields, &portalBillLine{portalBillOmitZeroRecord(r, fields), portalBillKey{fields[0][:len("2006-01-02")], fields[1], fields[2], fields[4]}}, nil
}

// portalBillSummaryPage adds up the notes saved with the details, so that the
// summary always agrees with the files next to it.
func portalBillSummaryPage(ctx context.Context, t exportcenter.Task) (exportcenter.Page, error) {
	notes, err := t.Notes(ctx)
	if err != nil {
		return exportcenter.Page{}, err
	}
	sums, total := portalBillSums{}, portalBillSum{}
	for _, n := range notes {
		var lines []portalBillSum
		if err := json.Unmarshal(n, &lines); err != nil {
			return exportcenter.Page{}, err
		}
		for _, l := range lines {
			sums.merge(l)
			total.Rows += l.Rows
			total.Quota += l.Quota
		}
	}
	var out bytes.Buffer
	out.WriteString("\xEF\xBB\xBF")
	w := csv.NewWriter(&out)
	money := func(quota int64) string { return "¥" + big.NewRat(quota, 500000).FloatString(6) }
	rows := [][]string{{"日期（北京时间）", "账户名", "令牌名", "模型", "消费记录数", "折后价格（元）"}}
	for _, l := range sums.lines() {
		rows = append(rows, []string{l.Day, l.Member, l.Token, l.Model, strconv.FormatInt(l.Rows, 10), money(l.Quota)})
	}
	rows = append(rows, []string{"合计", "", "", "", strconv.FormatInt(total.Rows, 10), money(total.Quota)})
	if err := w.WriteAll(rows); err != nil {
		return exportcenter.Page{}, err
	}
	return exportcenter.Page{CSV: out.Bytes(), Done: true}, nil
}
