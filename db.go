package main

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// Connect to PostgreSQL and verify the connection.
func connectDB(ctx context.Context, dsn string) (*pgx.Conn, error) {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("connect to database: %w", err)
	}

	if err := conn.Ping(ctx); err != nil {
		_ = conn.Close(context.Background())
		return nil, fmt.Errorf("ping database: %w", err)
	}

	return conn, nil
}

// Create a source table if it doesn't already exist.
func ensureSourceUsersTable(ctx context.Context, conn *pgx.Conn) error {
	query := `
            CREATE TABLE IF NOT EXISTS public.users (
                id BIGINT PRIMARY KEY,
                name TEXT NOT NULL,
                email TEXT UNIQUE NOT NULL,
                age INTEGER
            );
        `

	_, err := conn.Exec(ctx, query)
	if err != nil {
		return fmt.Errorf("create source users table: %w", err)
	}

	return nil
}
