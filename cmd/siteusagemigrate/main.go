// siteusagemigrate is a separately invoked maintenance tool, not a worker.
package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/pgstore"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Getenv, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, args []string, getenv func(string) string, out, errout io.Writer) int {
	flags := flag.NewFlagSet("siteusagemigrate", flag.ContinueOnError)
	flags.SetOutput(io.Discard) // Never echo an invalid argument containing a DSN.
	apply := flags.Bool("apply", false, "apply expand-only site usage migrations")
	confirm := flags.String("confirm", "", "required with --apply: APPLY_SITE_USAGE_SCHEMA")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(out, "siteusagemigrate [--apply --confirm=APPLY_SITE_USAGE_SCHEMA]; target: SITE_USAGE_DATABASE_URL")
			return 0
		}
		fmt.Fprintln(errout, "invalid maintenance arguments")
		return 2
	}
	if flags.NArg() != 0 || (*apply && *confirm != "APPLY_SITE_USAGE_SCHEMA") || (!*apply && *confirm != "") {
		fmt.Fprintln(errout, "invalid maintenance arguments")
		return 2
	}
	dsn := strings.TrimSpace(getenv("SITE_USAGE_DATABASE_URL"))
	if dsn == "" {
		fmt.Fprintln(errout, "SITE_USAGE_DATABASE_URL must reference the dedicated target")
		return 2
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		fmt.Fprintln(errout, "site usage connection configuration rejected")
		return 1
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if *apply {
		var applied int
		applied, err = pgstore.Migrate(ctx, db)
		if err == nil {
			fmt.Fprintf(out, "site usage migrations applied: %d\n", applied)
		}
	} else {
		err = pgstore.CheckCompatibility(ctx, db)
		if err == nil {
			fmt.Fprintln(out, "site usage schema compatible")
		}
	}
	if err != nil {
		if errors.Is(err, pgstore.ErrDirectoryHistoryUnverified) {
			fmt.Fprintln(errout, "legacy directory publication requires verification; original data retained; use a separately reviewed recovery procedure")
			return 1
		}
		// Driver errors may contain addresses, credentials or SQL values.
		fmt.Fprintln(errout, "site usage schema operation failed; target unchanged or result requires recheck")
		return 1
	}
	return 0
}
