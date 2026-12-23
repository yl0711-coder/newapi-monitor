package pgstore

import (
	"context"
	"database/sql/driver"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

type planConnector struct{ calls atomic.Int32 }

func (c *planConnector) Connect(context.Context) (driver.Conn, error) {
	c.calls.Add(1)
	return &planConnection{}, nil
}
func (c *planConnector) Driver() driver.Driver { return nil }

type planConnection struct{}

func (*planConnection) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (*planConnection) Begin() (driver.Tx, error)           { return nil, errors.New("unused") }
func (*planConnection) Close() error                        { return nil }

func TestPoolPlanFlagsBudgetsAndBoundedWaiting(t *testing.T) {
	for _, flags := range [][2]bool{{false, false}, {true, false}, {false, true}, {true, true}} {
		c := &planConnector{}
		plan := PoolPlan{Scope: siteusage.Scope{SiteID: siteusage.HongKongSite, SourceEpoch: 1}, ImportEnabled: flags[0], ViewEnabled: flags[1], Writer: c, Readers: []ReadPoolPlan{{"report", 1, c}, {"auth", 1, c}}}
		pools, e := OpenPools(plan)
		if e != nil {
			t.Fatal(e)
		}
		if c.calls.Load() != 0 {
			t.Fatal("eager connection")
		}
		w, we := pools.WriterDB()
		if (we == nil) != flags[0] {
			t.Fatal(flags, we)
		}
		r, re := pools.ReadDB("report")
		if (re == nil) != flags[1] {
			t.Fatal(flags, re)
		}
		if flags[0] {
			if w.Stats().MaxOpenConnections != 1 {
				t.Fatal(w.Stats())
			}
		}
		if flags[1] {
			if r.Stats().MaxOpenConnections != 1 {
				t.Fatal(r.Stats())
			}
			conn, e := r.Conn(context.Background())
			if e != nil {
				t.Fatal(e)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
			blocked, e := r.Conn(ctx)
			cancel()
			if blocked != nil || !errors.Is(e, context.DeadlineExceeded) {
				t.Fatal(e)
			}
			if e = conn.Close(); e != nil {
				t.Fatal(e)
			}
		}
		if e = pools.Close(); e != nil {
			t.Fatal(e)
		}
	}
}
func TestPoolPlanRejectsBeforeAnyConnection(t *testing.T) {
	c := &planConnector{}
	valid := PoolPlan{Scope: siteusage.Scope{SiteID: siteusage.HongKongSite, SourceEpoch: 1}, ImportEnabled: true, ViewEnabled: true, Writer: c, Readers: []ReadPoolPlan{{"read", 2, c}}}
	for _, change := range []func(*PoolPlan){
		func(p *PoolPlan) { p.Scope.SiteID = siteusage.MainSite },
		func(p *PoolPlan) { p.Writer = nil },
		func(p *PoolPlan) { p.Readers = nil },
		func(p *PoolPlan) { p.Readers = []ReadPoolPlan{{"read", 2, c}, {"auth", 1, c}} },
		func(p *PoolPlan) { p.Readers = []ReadPoolPlan{{"same", 1, c}, {"same", 1, c}} },
		func(p *PoolPlan) { p.Readers = []ReadPoolPlan{{"bad name", 1, c}} },
		func(p *PoolPlan) { p.Readers = []ReadPoolPlan{{"read", 0, c}} },
		func(p *PoolPlan) { p.Readers = []ReadPoolPlan{{"read", 1, nil}} },
	} {
		p := valid
		change(&p)
		v, e := OpenPools(p)
		if v != nil || !errors.Is(e, ErrPoolPlan) {
			t.Fatal(e)
		}
	}
	if c.calls.Load() != 0 {
		t.Fatal("invalid plan opened connection")
	}
}
