package monitor

import (
	"sort"
	"testing"
)

func TestReplaceSelectablePairsKeepsSetAndRowsWhenUnchanged(t *testing.T) {
	m := newTestMonitor(t)
	read := func() []string {
		var rows []SelectablePair
		if err := m.storeDB.Find(&rows).Error; err != nil {
			t.Fatal(err)
		}
		out := make([]string, 0, len(rows))
		for _, r := range rows {
			out = append(out, r.Grp+"/"+r.Model)
		}
		sort.Strings(out)
		return out
	}
	rowids := func() []int64 {
		var ids []int64
		if err := m.storeDB.Raw(`SELECT rowid FROM selectable_pairs ORDER BY rowid`).Scan(&ids).Error; err != nil {
			t.Fatal(err)
		}
		return ids
	}
	a := []SelectablePair{{Grp: "g", Model: "m1"}, {Grp: "g", Model: "m2"}, {Grp: "g", Model: "m1"}}
	if err := m.replaceSelectablePairs(a); err != nil {
		t.Fatal(err)
	}
	before := rowids()
	if err := m.replaceSelectablePairs([]SelectablePair{{Grp: "g", Model: "m2"}, {Grp: "g", Model: "m1"}}); err != nil {
		t.Fatal(err)
	}
	if got := rowids(); len(got) != 2 || got[0] != before[0] || got[1] != before[1] {
		t.Fatalf("an unchanged set must not be rewritten: before=%v after=%v", before, got)
	}
	if err := m.replaceSelectablePairs([]SelectablePair{{Grp: "g", Model: "m3"}}); err != nil {
		t.Fatal(err)
	}
	if got := read(); len(got) != 1 || got[0] != "g/m3" {
		t.Fatalf("a changed set must replace the table, got %v", got)
	}
	if err := m.replaceSelectablePairs(nil); err != nil {
		t.Fatal(err)
	}
	if got := read(); len(got) != 0 {
		t.Fatalf("an empty set must clear the table, got %v", got)
	}
}
