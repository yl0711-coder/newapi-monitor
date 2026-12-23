package wirev1

import (
	"math"
	"testing"
)

func TestApprovedShardSetIsImmutableCanonicalAndRestricted(t *testing.T) {
	ids := []int64{math.MaxInt64, 0, 1}
	tr, e := trusted().WithShards(ids...)
	if e != nil {
		t.Fatal(e)
	}
	ids[1] = 9
	same, e := trusted().WithShards(1, 0, math.MaxInt64)
	if e != nil || same != tr {
		t.Fatal(e)
	}
	for _, id := range []int64{0, 1, math.MaxInt64, 9} {
		b := tr.Binding
		b.ShardID = id
		if tr.Accepts(b) == (id == 9) {
			t.Fatal(id)
		}
		b.Project = "different-project"
		if tr.Accepts(b) {
			t.Fatal("project broadened")
		}
	}
	for _, ids := range [][]int64{nil, {1}, {-1, 0}, {0, 0}, make([]int64, 1025)} {
		if _, e := trusted().WithShards(ids...); e == nil {
			t.Fatal(ids)
		}
	}
}
