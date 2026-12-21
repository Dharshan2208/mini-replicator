package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pglogrepl"
)

func run() error {
	// ctx := context.Background()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg := loadConfig()

	// 1. Connect to source.
	source, err := connectDB(ctx, cfg.SourceDSN)
	if err != nil {
		return err
	}
	defer source.Close(context.Background())

	// 2. Connect to destination.
	dest, err := connectDB(ctx, cfg.DestDSN)
	if err != nil {
		return err
	}
	defer dest.Close(context.Background())

	fmt.Println("Connected to source and destination.")

	// 3. Ensure source table exists.
	if err := ensureSourceUsersTable(ctx, source); err != nil {
		return err
	}

	// 4. Inspect source schema.
	schema, err := readTableSchema(ctx, source, cfg.Schema, cfg.Table)
	if err != nil {
		return err
	}

	// 5. Generate destination DDL.
	ddl, err := buildCreateTableSQL(schema)
	if err != nil {
		return err
	}

	// 6. Apply schema to destination.
	if err := applySchemaToDest(ctx, dest, ddl); err != nil {
		return err
	}

	// 7. Ensure destination tables exists and check for saved state
	if err := ensureMigrationStateTable(ctx, dest); err != nil {
		return err
	}
	migState, found, err := loadMigrationState(ctx, dest, cfg.SlotName)
	if err != nil {
		return err
	}
	fmt.Printf("PID = %d\n", os.Getpid())

	// 8. Generating load
	loadCtx, cancelLoad := context.WithCancel(ctx)
	defer cancelLoad()

	var wg sync.WaitGroup
	errCh := make(chan error, 1)

	wg.Add(1)
	go runLoadGenerator(loadCtx, LoadConfig{
		DSN:      cfg.SourceDSN,
		Interval: cfg.LoadInterval,
	}, &wg, errCh)

	// helper to stop load cleanly on early error/exit
	stopLoad := func() {
		cancelLoad()
		wg.Wait()
	}

	var startLSN pglogrepl.LSN

	if found && migState.Phase == phaseStreaming {
		startLSN = migState.AppliedLSN
		fmt.Printf("Resuming from _migration_state: slot=%s applied_lsn=%s\n",
			migState.SlotName, migState.AppliedLSN)
	} else {
		// letting the laod run so source has active writes before/during snapshot
		warmup := time.NewTimer(1 * time.Second)
		select {
		case loadErr := <-errCh:
			warmup.Stop()
			stopLoad()
			return loadErr
		case <-ctx.Done():
			warmup.Stop()
			stopLoad()
			return ctx.Err()
		case <-warmup.C:
		}

		// 8.taking consistent snapshot whole load is still running
		snap, err := takeConsistentSnapshot(ctx, cfg, source, dest, cfg.PublicationName, cfg.SlotName)
		if err != nil {
			stopLoad()
			return err
		}
		fmt.Printf("\nSnapshot completed: slot=%s consistent_point=%s snapshot=%s rows_copied=%d\n",
			snap.SlotName, snap.ConsistentPoint, snap.SnapshotName, snap.RowsCopied)

		startLSN, err = pglogrepl.ParseLSN(snap.ConsistentPoint)
		if err != nil {
			stopLoad()
			return fmt.Errorf("parse consistent_point %q: %w",
				snap.ConsistentPoint, err)
		}
	}

	// 9. Start CDC streaming from consistent_point while load keeps running.
	cdcCtx, cancelCDC := context.WithCancel(ctx)
	defer cancelCDC()

	var cdcWG sync.WaitGroup
	cdcErrCh := make(chan error, 1)

	cdcWG.Add(1)
	go runCDC(cdcCtx, CDCConfig{
		SourceDSN:       cfg.SourceDSN,
		DestDSN:         cfg.DestDSN,
		SlotName:        cfg.SlotName,
		PublicationName: cfg.PublicationName,
		StartLSN:        startLSN,
	}, &cdcWG, cdcErrCh)

	stopCDC := func() {
		cancelCDC()
		cdcWG.Wait()
	}

	// 10. Let load + CDC run concurrently for 5s.
	postTimer := time.NewTimer(15 * time.Second)
	defer postTimer.Stop()

	var loadErr, cdcErr error
	select {
	case loadErr = <-errCh:
	case cdcErr = <-cdcErrCh:
	case <-ctx.Done():
		fmt.Println("\nShutdown signal received...")
	case <-postTimer.C:
		fmt.Println("\nLoad window finished, stopping load generator...")
	}

	stopLoad()

	// 11. Give CDC 1s to drain final committed WAL records after load stopped.
	if loadErr == nil && cdcErr == nil && ctx.Err() == nil {
		drainTimer := time.NewTimer(1 * time.Second)
		select {
		case cdcErr = <-cdcErrCh:
		case <-ctx.Done():
		case <-drainTimer.C:
		}
		drainTimer.Stop()
	}

	stopCDC()

	if loadErr != nil {
		return loadErr
	}
	if cdcErr != nil {
		return cdcErr
	}

	fmt.Println("\nReplication window completed.")
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
