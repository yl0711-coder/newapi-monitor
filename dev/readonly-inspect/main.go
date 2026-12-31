// Command readonly-inspect runs five bounded, read-only production lookups.
//
// It connects only as monitor_ro, only through the local SSH tunnel and only to
// the nexusapi database; anything else ends the program before connecting.
// Never add write statements, arbitrary SQL, or columns that hold credentials.
package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

const (
	requiredUser     = "monitor_ro"
	requiredDatabase = "nexusapi"
	defaultPort      = "13316"
	dockerHost       = "host.docker.internal" // The same tunnel as seen from a container.
	loopback         = "127.0.0.1"
)

const modeHelp = "set exactly one mode: -channels, -requests, -usage-users/-usage-from/-usage-to, -raw-page-user|-raw-page-email with -raw-page-hour, or -finance-credit-from/-finance-credit-to"

// inspector carries what the lookups need. Tests replace open and wait.
type inspector struct {
	db   *sql.DB
	out  io.Writer
	log  io.Writer
	wait func(context.Context, time.Duration) error
}
type lookup func(*inspector) error

func main() {
	os.Exit(run(os.Args[1:], os.Getenv, openTunnel, sleep, os.Stdout, os.Stderr))
}

func run(args []string, env func(string) string, open func(*mysql.Config) (*sql.DB, error), wait func(context.Context, time.Duration) error, stdout, stderr io.Writer) int {
	secrets := newRedactor("")
	fail := func(e error) int {
		_, _ = fmt.Fprintln(stderr, "readonly-inspect: "+secrets.text(e.Error()))
		return 1
	}
	// Arguments are checked before the connection settings are even read.
	query, e := parseLookup(args)
	if e != nil {
		return fail(e)
	}
	cfg, e := tunnelConfig(env("NEWAPI_LOG_DSN"), env("MONITOR_PROD_READONLY_DB_PORT"))
	if e != nil {
		return fail(e)
	}
	secrets = newRedactor(cfg.Passwd)
	db, e := open(cfg)
	if e != nil {
		return fail(fmt.Errorf("open database: %w", e))
	}
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if e = query(&inspector{db: db, out: secrets.writer(stdout), log: secrets.writer(stderr), wait: wait}); e != nil {
		return fail(e)
	}
	return 0
}

// tunnelConfig accepts exactly one destination. Errors never repeat the DSN,
// because a malformed one may contain the password anywhere.
func tunnelConfig(dsn, port string) (*mysql.Config, error) {
	if dsn == "" {
		return nil, errors.New("NEWAPI_LOG_DSN is not set")
	}
	if port == "" {
		port = defaultPort
	}
	if n, e := strconv.Atoi(port); e != nil || n < 1024 || n > 65535 || strconv.Itoa(n) != port {
		return nil, errors.New("MONITOR_PROD_READONLY_DB_PORT must be a port between 1024 and 65535")
	}
	in, e := mysql.ParseDSN(dsn)
	if e != nil {
		return nil, errors.New("NEWAPI_LOG_DSN is not a valid MySQL DSN")
	}
	if in.User != requiredUser {
		return nil, errors.New("refusing to connect: the database user must be " + requiredUser)
	}
	host, dsnPort, e := net.SplitHostPort(in.Addr)
	if e != nil || in.Net != "tcp" || host != loopback && host != dockerHost || dsnPort != port {
		return nil, errors.New("refusing to connect: the address must be the local tunnel " + loopback + ":" + port)
	}
	if in.DBName != requiredDatabase {
		return nil, errors.New("refusing to connect: the database must be " + requiredDatabase)
	}
	// Take over only identity and TLS. Other DSN options, such as local files,
	// several statements at once or session variables, have no effect here.
	cfg := mysql.NewConfig()
	cfg.User, cfg.Passwd, cfg.Net, cfg.DBName = in.User, in.Passwd, "tcp", in.DBName
	cfg.Addr = net.JoinHostPort(loopback, port)
	cfg.TLSConfig, cfg.TLS = in.TLSConfig, in.TLS
	cfg.Timeout, cfg.ReadTimeout, cfg.WriteTimeout = 10*time.Second, 30*time.Second, 10*time.Second
	cfg.Logger = &mysql.NopLogger{}
	cfg.Params = map[string]string{"max_execution_time": "5000", "transaction_read_only": "1"}
	return cfg, nil
}
func openTunnel(cfg *mysql.Config) (*sql.DB, error) {
	c, e := mysql.NewConnector(cfg)
	if e != nil {
		return nil, e
	}
	return sql.OpenDB(c), nil
}
func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

type options struct {
	channels, requests, usageUsers, email                      string
	usageFrom, usageTo, rawUser, rawHour, creditFrom, creditTo int64
}

// parseLookup selects one of the five lookups and validates its arguments.
func parseLookup(args []string) (lookup, error) {
	var o options
	fs := flag.NewFlagSet("readonly-inspect", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&o.channels, "channels", "", "comma-separated channel IDs")
	fs.StringVar(&o.requests, "requests", "", "comma-separated Request IDs")
	fs.StringVar(&o.usageUsers, "usage-users", "", "comma-separated user IDs")
	fs.Int64Var(&o.usageFrom, "usage-from", 0, "inclusive UTC unix timestamp")
	fs.Int64Var(&o.usageTo, "usage-to", 0, "exclusive UTC unix timestamp")
	fs.Int64Var(&o.rawUser, "raw-page-user", 0, "one user ID")
	fs.StringVar(&o.email, "raw-page-email", "", "one user by email")
	fs.Int64Var(&o.rawHour, "raw-page-hour", 0, "UTC hour unix timestamp")
	fs.Int64Var(&o.creditFrom, "finance-credit-from", 0, "inclusive UTC unix timestamp")
	fs.Int64Var(&o.creditTo, "finance-credit-to", 0, "exclusive UTC unix timestamp")
	// The flag package quotes the offending value, so its message is not shown.
	if e := fs.Parse(args); e != nil || fs.NArg() != 0 {
		return nil, errors.New("invalid arguments; " + modeHelp)
	}
	modes := map[string]bool{}
	fs.Visit(func(f *flag.Flag) {
		mode, _, _ := strings.Cut(f.Name, "-")
		modes[mode] = true
	})
	if len(modes) != 1 {
		return nil, errors.New(modeHelp)
	}
	switch {
	case modes["channels"]:
		ids, e := parseIDs(o.channels, 100)
		return func(i *inspector) error { return i.channels(ids) }, e
	case modes["requests"]:
		ids, e := parseRequestIDs(o.requests)
		return func(i *inspector) error { return i.requests(ids) }, e
	case modes["usage"]:
		ids, e := parseIDs(o.usageUsers, 200)
		if e == nil {
			e = validateUsageWindow(o.usageFrom, o.usageTo)
		}
		return func(i *inspector) error { return i.usage(ids, o.usageFrom, o.usageTo) }, e
	case modes["raw"]:
		e := validateRawPage(o)
		return func(i *inspector) error { return i.rawPages(o.rawUser, o.email, o.rawHour) }, e
	default:
		e := validateCreditWindow(o.creditFrom, o.creditTo, time.Now())
		return func(i *inspector) error { return i.credit(o.creditFrom, o.creditTo) }, e
	}
}
