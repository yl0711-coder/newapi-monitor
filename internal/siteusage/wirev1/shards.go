package wirev1

import (
	"sort"
	"strconv"
	"strings"
)

// WithShards snapshots an explicit approved set. Callers cannot mutate it
// afterwards. PG still rechecks the actual decoded shard under its fence.
func (t Trust) WithShards(ids ...int64) (Trust, error) {
	if len(ids) == 0 || len(ids) > 1024 {
		return Trust{}, ErrTrust
	}
	ids = append([]int64(nil), ids...)
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	parts := make([]string, len(ids))
	for i, id := range ids {
		if id < 0 || i > 0 && ids[i-1] == id {
			return Trust{}, ErrTrust
		}
		parts[i] = strconv.FormatInt(id, 10)
	}
	t.shards = "," + strings.Join(parts, ",") + ","
	if t.Validate() != nil {
		return Trust{}, ErrTrust
	}
	return t, nil
}

func (t Trust) allowsShard(id int64) bool {
	if t.shards == "" {
		return id == t.Binding.ShardID
	}
	return strings.Contains(t.shards, ","+strconv.FormatInt(id, 10)+",")
}

// Accepts never broadens project, store, site or namespace trust.
func (t Trust) Accepts(b Binding) bool {
	return b.valid() && b.Site == t.Binding.Site && b.Project == t.Binding.Project &&
		b.Logstore == t.Binding.Logstore && t.allowsShard(b.ShardID)
}
