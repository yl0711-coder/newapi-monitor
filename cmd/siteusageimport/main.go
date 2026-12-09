// Command siteusageimport imports one previously verified archive into a
// dedicated site-usage SQLite file. It has no cloud clients or scheduler.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"time"

	_ "github.com/glebarez/go-sqlite"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

func main() {
	if err := runMain(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// runMain keeps the deferred cancellations inside a returning function, so
// they run before main exits with a status.
func runMain() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return run(ctx, os.Args[1:], os.Stdout)
}

func run(ctx context.Context, args []string, out io.Writer) error {
	f := flag.NewFlagSet("siteusageimport", flag.ContinueOnError)
	path := f.String("db", "", "absolute path of the dedicated HK usage SQLite file")
	key := f.String("archive-key", "", "key of the exact archived batch")
	digest := f.String("sha256", "", "independently recorded archive digest")
	input := f.String("input", "", "local archived batch file")
	if err := f.Parse(args); err != nil {
		return err
	}
	if !filepath.IsAbs(*path) || *input == "" || *key == "" || len(*digest) != 64 || f.NArg() != 0 {
		return errors.New("provide -db, -input, -archive-key and -sha256")
	}
	body, err := readArchive(*input)
	if err != nil {
		return err
	}
	if err := siteusage.ValidateArchive(*key, *digest, body); err != nil {
		return err
	}
	dsn := url.URL{Scheme: "file", Path: *path, RawQuery: "mode=rwc&_pragma=busy_timeout(1000)"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	store, err := siteusage.OpenSQLite(ctx, db)
	if err != nil {
		return err
	}
	receipt, err := store.ImportArchive(ctx, *key, *digest, body)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(receipt)
}

func readArchive(path string) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	st, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() || st.Size() < 1 || st.Size() > siteusage.MaxBatchBytes {
		return nil, siteusage.ErrBatch
	}
	return io.ReadAll(io.LimitReader(file, siteusage.MaxBatchBytes+1))
}
