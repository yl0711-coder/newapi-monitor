package customeranalysis

import "testing"

func TestHistogramP95Intervals(t *testing.T) {
	for _, tc := range []struct {
		bins     [6]int64
		observed int64
		lower    int64
		upper    *int64
		missing  bool
	}{
		{missing: true},
		{bins: [6]int64{-1, 0, 0, 0, 0, 2}, observed: 1, missing: true},
		{bins: [6]int64{1}, observed: 2, missing: true},
		{bins: [6]int64{1, 0, 0, 0, 0, 1}, observed: 2, lower: 10000},
		{bins: [6]int64{100}, observed: 100, lower: 0, upper: func() *int64 { x := int64(500); return &x }()},
		{bins: [6]int64{1<<63 - 1, 1}, observed: 1, missing: true},
	} {
		r := HistogramP95(tc.bins, tc.observed)
		if tc.missing {
			if r != nil {
				t.Fatal("invalid histogram accepted")
			}
			continue
		}
		if r == nil || r.LowerMS != tc.lower || (r.UpperMS == nil) != (tc.upper == nil) {
			t.Fatalf("%+v -> %+v", tc, r)
		}
		if tc.upper != nil && *r.UpperMS != *tc.upper {
			t.Fatal("wrong interval")
		}
	}
}
