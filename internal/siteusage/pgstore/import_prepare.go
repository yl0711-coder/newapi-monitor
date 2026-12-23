package pgstore

import (
	"crypto/sha256"
	"encoding/hex"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
	"sort"
)

type preparedRecord struct {
	record wirev1.Record
	fp     []byte
}
type preparedImport struct {
	archive    wirev1.Verified
	batch      wirev1.Batch
	records    []preparedRecord
	ids, hours []int64
	hourCount  map[int64]int
	hourDigest map[int64][]byte
}

func prepareImport(v wirev1.Verified) (preparedImport, error) {
	p := preparedImport{archive: v, hourCount: map[int64]int{}, hourDigest: map[int64][]byte{}}
	b, e := v.Batch()
	if e != nil {
		return p, e
	}
	p.batch = b
	members := map[int64]map[int64][]byte{}
	for _, r := range b.Records {
		fp, e := r.Fingerprint()
		if e != nil {
			return p, e
		}
		raw, e := hex.DecodeString(fp)
		if e != nil {
			return p, e
		}
		p.records = append(p.records, preparedRecord{r, raw})
		p.ids = append(p.ids, r.SourceLogID)
		h := r.CreatedAt / 3600 * 3600
		p.hourCount[h]++
		if members[h] == nil {
			members[h] = map[int64][]byte{}
			p.hours = append(p.hours, h)
		}
		members[h][r.SourceLogID] = raw
	}
	sort.Slice(p.hours, func(i, j int) bool { return p.hours[i] < p.hours[j] })
	for _, h := range p.hours {
		keys := []int64{}
		for id := range members[h] {
			keys = append(keys, id)
		}
		sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
		sum := sha256.New()
		for _, id := range keys {
			_, _ = sum.Write(members[h][id])
		}
		p.hourDigest[h] = sum.Sum(nil)
	}
	return p, nil
}
