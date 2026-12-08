package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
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

	// 7. Generating load
	loadCtx, cancelLoad := context.WithCancel(ctx)
	defer cancelLoad()

	var wg sync.WaitGroup
	errCh := make(chan error, 1)

	wg.Add(1)
	go runLoadGenerator(loadCtx, LoadConfig{
		DSN:      cfg.SourceDSN,
		Interval: cfg.LoadInterval,
	}, &wg, errCh)

	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()

	var loadErr error
	select {
	case loadErr = <-errCh:
	case <-ctx.Done():
		fmt.Println("\nShutdown signal received, stopping load generator...")
	case <-timer.C:
		fmt.Println("\nLoad window finished, stopping load generator...")
	}

	cancelLoad()
	wg.Wait()
	if loadErr != nil {
		return loadErr
	}

	fmt.Println("\nSource schema:")
	fmt.Printf("%+v\n", schema)

	fmt.Println("\nGenerated destination DDL:")
	fmt.Println(ddl)

	fmt.Println("\nSchema replication completed.")

	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
