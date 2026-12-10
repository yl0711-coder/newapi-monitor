package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/yl0711-coder/newapi-monitor/monitor"
)

// runVerifyStoreIntegrityCommand is deliberately an explicit offline command.
// It never loads application settings or starts workers; the operator must
// stop every writer before running it against a persistent volume.
func runVerifyStoreIntegrityCommand(args []string, out *os.File) error {
	fs := flag.NewFlagSet("verify-store-integrity", flag.ContinueOnError)
	fs.SetOutput(out)
	path := fs.String("path", "", "SQLite file to verify")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *path == "" && fs.NArg() == 1 {
		*path = fs.Arg(0)
	}
	if *path == "" {
		return errors.New("verify-store-integrity requires --path")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := monitor.VerifyStoreIntegrityForMaintenance(ctx, *path); err != nil {
		return fmt.Errorf("offline SQLite integrity verification failed: %w", err)
	}
	fmt.Fprintf(out, "offline SQLite integrity verification passed: %s\n", *path)
	return nil
}

func runPrepareMigrationRecoveryCommand(args []string, out *os.File) error {
	fs := flag.NewFlagSet("prepare-migration-recovery", flag.ContinueOnError)
	fs.SetOutput(out)
	mainPath := fs.String("main", "", "stopped current main-store copy")
	factsPath := fs.String("facts", "", "stopped current usage-store copy")
	dir := fs.String("backup-dir", "", "new recovery output directory")
	runtimeMain := fs.String("runtime-main", "", "runtime absolute main path used by the migration pin")
	runtimeFacts := fs.String("runtime-facts", "", "runtime absolute usage path used by the migration pin")
	if err := fs.Parse(args); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	path, err := monitor.PrepareCompressedMigrationSnapshot(ctx, *mainPath, *factsPath, *dir, *runtimeMain, *runtimeFacts)
	if err != nil {
		return err
	}
	fmt.Fprintln(out, path)
	return nil
}

func runVacuumSharedStoreCommand(args []string, out *os.File) error {
	fs := flag.NewFlagSet("vacuum-shared-store", flag.ContinueOnError)
	fs.SetOutput(out)
	source := fs.String("path", "", "stopped shared Monitor store")
	output := fs.String("output", "", "new sibling output, never overwrites the source")
	recovery := fs.String("recovery", "", "verified current pre-migration recovery directory")
	hash := fs.String("manifest-sha256", "", "previously verified current recovery manifest SHA256")
	if err := fs.Parse(args); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	space, err := monitor.VacuumSharedStore(ctx, *source, *output, *recovery, *hash)
	_ = json.NewEncoder(out).Encode(space)
	return err
}
