package pgstore

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

var ErrPoolPlan = errors.New("invalid dedicated HK pool plan")

// ReadPoolPlan allocates part of the aggregate two-connection read budget to a
// dedicated capability/credential. Do not create a two-connection pool per role.
type ReadPoolPlan struct {
	Name        string
	Connections int
	Connector   driver.Connector
}
type PoolPlan struct {
	Scope                      siteusage.Scope
	ImportEnabled, ViewEnabled bool
	Writer                     driver.Connector
	Readers                    []ReadPoolPlan
}

// Pools owns only the connections opened here. It never borrows the main DB,
// installs schema, probes a source, starts workers or checks global readiness.
// One plan per application process; deployments must divide the aggregate
// budget across instances, not multiply it. All operations require bounded
// contexts (Writer and read/auth primitives already impose their deadlines).
type Pools struct {
	writer  *sql.DB
	readers map[string]*sql.DB
}

// OpenPools is lazy: no physical connection is opened until an operation needs
// it. Unused capabilities create no pools, even if credentials are supplied.
// Reporting/authentication roles retain distinct connectors and privileges.
func OpenPools(p PoolPlan) (*Pools, error) {
	if p.Scope.Validate() != nil || p.Scope.SiteID != siteusage.HongKongSite {
		return nil, ErrPoolPlan
	}
	out := &Pools{readers: make(map[string]*sql.DB)}
	if !p.ImportEnabled && !p.ViewEnabled {
		return out, nil
	}
	if p.ImportEnabled && p.Writer == nil {
		return nil, ErrPoolPlan
	}
	if p.ViewEnabled {
		sum := 0
		names := map[string]bool{}
		for _, r := range p.Readers {
			if !authReference.MatchString(r.Name) || names[r.Name] || r.Connector == nil || r.Connections < 1 || r.Connections > 2 {
				return nil, ErrPoolPlan
			}
			sum += r.Connections
			names[r.Name] = true
		}
		if sum < 1 || sum > 2 {
			return nil, ErrPoolPlan
		}
	}
	configure := func(c driver.Connector, n int) *sql.DB {
		db := sql.OpenDB(c)
		db.SetMaxOpenConns(n)
		db.SetMaxIdleConns(0)
		db.SetConnMaxLifetime(time.Minute)
		return db
	}
	if p.ImportEnabled {
		out.writer = configure(p.Writer, 1)
	}
	if p.ViewEnabled {
		for _, r := range p.Readers {
			out.readers[r.Name] = configure(r.Connector, r.Connections)
		}
	}
	return out, nil
}
func (p *Pools) WriterDB() (*sql.DB, error) {
	if p == nil || p.writer == nil {
		return nil, ErrPoolPlan
	}
	return p.writer, nil
}
func (p *Pools) ReadDB(name string) (*sql.DB, error) {
	if p == nil || p.readers[name] == nil {
		return nil, ErrPoolPlan
	}
	return p.readers[name], nil
}
func (p *Pools) Close() error {
	if p == nil {
		return nil
	}
	var errs []error
	if p.writer != nil {
		errs = append(errs, p.writer.Close())
	}
	for _, db := range p.readers {
		errs = append(errs, db.Close())
	}
	return errors.Join(errs...)
}
