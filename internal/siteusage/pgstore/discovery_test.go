package pgstore

import (
	"encoding/json"
	"errors"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
	"math"
	"strings"
	"testing"
	"time"
)

func TestDiscoveryRejectsUnboundedMalformedObservations(t *testing.T) {
	valid := func() scanChange {
		return scanChange{Expected: ScanPosition{Revision: 1, Round: 1}, Page: su.ArchivePage{Complete: true, Objects: []su.ArchiveCandidate{{Key: wirev1.NamespacePrefix + "batch=" + strings.Repeat("a", 64) + ".json", Size: 32, ETag: "tag", ModifiedAt: time.Unix(1797732000, 0)}}}}
	}
	cases := map[string]func(*scanChange){
		"revision":          func(c *scanChange) { c.Expected.Revision = 0 },
		"round_overflow":    func(c *scanChange) { c.Expected.Round = math.MaxInt64 },
		"revision_overflow": func(c *scanChange) { c.Expected.Revision = math.MaxInt64 },
		"token":             func(c *scanChange) { c.Page.Next = "bad\x00" },
		"end_token":         func(c *scanChange) { c.Page.Next = "unexpected" },
		"stuck":             func(c *scanChange) { c.Page.Complete = false },
		"over_limit":        func(c *scanChange) { c.Page.Objects = make([]su.ArchiveCandidate, 501) },
		"duplicate":         func(c *scanChange) { c.Page.Objects = append(c.Page.Objects, c.Page.Objects[0]) },
		"foreign_namespace": func(c *scanChange) { c.Page.Objects[0].Key = "foreign"; c.Page.Objects[0].Unexpected = true },
		"wrong_flag":        func(c *scanChange) { c.Page.Objects[0].Unexpected = true },
		"bad_time":          func(c *scanChange) { c.Page.Objects[0].ModifiedAt = time.Unix(1, 1) },
		"negative_size":     func(c *scanChange) { c.Page.Objects[0].Size = -1 },
		"etag":              func(c *scanChange) { c.Page.Objects[0].ETag = string([]byte{0xff}) },
		"restart_with_page": func(c *scanChange) { c.Restart = true; c.Expected.Continuation = "old" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			c := valid()
			mutate(&c)
			if _, e := c.canonical(); !errors.Is(e, ErrScanInput) {
				t.Fatal(e)
			}
		})
	}
	c := valid()
	if _, e := c.canonical(); e != nil {
		t.Fatal(e)
	}
	c.Page.Objects[0].ModifiedAt = c.Page.Objects[0].ModifiedAt.In(time.FixedZone("test", 3600))
	a, e := c.canonical()
	if e != nil {
		t.Fatal(e)
	}
	b, e := valid().canonical()
	if e != nil {
		t.Fatal(e)
	}
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	if string(x) != string(y) {
		t.Fatal("time zone changes page digest")
	}
}
