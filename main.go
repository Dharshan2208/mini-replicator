package main

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/jackc/pgx/v5"
)

type Column struct {
	Name       string
	DataType   string
	IsNullable bool
	OrdinalPos int
}

type TableSchema struct {
	Schema      string
	Name        string
	Columns     []Column
	PrimaryKeys []string
}

// Connect to PostgreSQL and verify the connection.
func connectDB(ctx context.Context, dsn string) (*pgx.Conn, error) {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("connect to database: %w", err)
	}

	if err := conn.Ping(ctx); err != nil {
		conn.Close(ctx)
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

func readColumns(ctx context.Context, conn *pgx.Conn, schemaName, tableName string) ([]Column, error) {
	const query = `
		SELECT column_name, data_type, is_nullable, ordinal_position
		FROM information_schema.columns
		WHERE table_schema = $1 AND table_name = $2
		ORDER BY ordinal_position;
	`
	rows, err := conn.Query(ctx, query, schemaName, tableName)
	if err != nil {
		return nil, fmt.Errorf("query table columns: %w", err)
	}
	defer rows.Close()

	var cols []Column
	for rows.Next() {
		var col Column
		var nullable string
		if err := rows.Scan(&col.Name, &col.DataType, &nullable,
			&col.OrdinalPos); err != nil {
			return nil, fmt.Errorf("scan column: %w", err)
		}
		col.IsNullable = nullable == "YES"
		cols = append(cols, col)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate columns: %w", err)
	}
	return cols, nil
}

func readPrimaryKeys(ctx context.Context, conn *pgx.Conn, schemaName,
	tableName string,
) ([]string, error) {
	const query = `
		SELECT kcu.column_name
		FROM information_schema.table_constraints tc
		JOIN information_schema.key_column_usage kcu
			ON tc.constraint_schema = kcu.constraint_schema
			AND tc.constraint_name = kcu.constraint_name
			AND tc.table_schema = kcu.table_schema
			AND tc.table_name = kcu.table_name
		WHERE tc.constraint_type = 'PRIMARY KEY'
			AND tc.table_schema = $1
			AND tc.table_name = $2
		ORDER BY kcu.ordinal_position;
	`
	rows, err := conn.Query(ctx, query, schemaName, tableName)
	if err != nil {
		return nil, fmt.Errorf("query primary keys: %w", err)
	}
	defer rows.Close()

	var pks []string
	for rows.Next() {
		var pk string
		if err := rows.Scan(&pk); err != nil {
			return nil, fmt.Errorf("scan primary key: %w", err)
		}
		pks = append(pks, pk)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate primary keys: %w", err)
	}
	return pks, nil
}

func readTableSchema(ctx context.Context, conn *pgx.Conn, schemaName, tableName string) (TableSchema, error) {
	cols, err := readColumns(ctx, conn, schemaName, tableName)
	if err != nil {
		return TableSchema{}, err
	}
	if len(cols) == 0 {
		return TableSchema{}, fmt.Errorf("table %s.%s does not exist or has no visible columns", schemaName, tableName)
	}
	pks, err := readPrimaryKeys(ctx, conn, schemaName, tableName)
	if err != nil {
		return TableSchema{}, err
	}
	return TableSchema{
		Schema:      schemaName,
		Name:        tableName,
		Columns:     cols,
		PrimaryKeys: pks,
	}, nil
}

// Quote PostgreSQL identifiers safely.
func quoteIdentifier(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

// Generate destination CREATE TABLE SQL.
func buildCreateTableSQL(ts TableSchema) (string, error) {
	if len(ts.Columns) == 0 {
		return "", fmt.Errorf("table must have at least one column")
	}

	if len(ts.PrimaryKeys) == 0 {
		return "", fmt.Errorf("table must have a primary key")
	}

	if ts.Schema == "" || ts.Name == "" {
		return "", fmt.Errorf("schema and table names cannot be empty")
	}

	// Validate primary key references.
	columnSet := make(map[string]bool)
	for _, col := range ts.Columns {
		columnSet[col.Name] = true
	}

	for _, pk := range ts.PrimaryKeys {
		if !columnSet[pk] {
			return "", fmt.Errorf("primary key column %q not found", pk)
		}
	}

	var definitions []string

	for _, col := range ts.Columns {
		if col.Name == "" || col.DataType == "" {
			return "", fmt.Errorf("column name and data type cannot be empty")
		}

		definition := fmt.Sprintf(
			"%s %s",
			quoteIdentifier(col.Name),
			col.DataType,
		)

		if !col.IsNullable {
			definition += " NOT NULL"
		}

		definitions = append(definitions, definition)
	}

	var pkColumns []string

	for _, pk := range ts.PrimaryKeys {
		pkColumns = append(pkColumns, quoteIdentifier(pk))
	}

	pkDefinition := fmt.Sprintf(
		"PRIMARY KEY (%s)",
		strings.Join(pkColumns, ", "),
	)

	definitions = append(definitions, pkDefinition)

	ddl := fmt.Sprintf(
		"CREATE TABLE IF NOT EXISTS %s.%s (\n    %s\n);",
		quoteIdentifier(ts.Schema),
		quoteIdentifier(ts.Name),
		strings.Join(definitions, ",\n    "),
	)

	return ddl, nil
}

// Execute generated DDL on the destination.
func applySchemaToDest(ctx context.Context, dest *pgx.Conn, ddl string) error {
	_, err := dest.Exec(ctx, ddl)
	if err != nil {
		return fmt.Errorf("apply schema to destination: %w", err)
	}

	return nil
}

func run() error {
	ctx := context.Background()

	sourceDSN := "postgres://user:password@localhost:5433/postgres?sslmode=disable"
	destDSN := "postgres://user:password@localhost:5434/postgres?sslmode=disable"

	// 1. Connect to source.
	source, err := connectDB(ctx, sourceDSN)
	if err != nil {
		return err
	}
	defer source.Close(ctx)

	// 2. Connect to destination.
	dest, err := connectDB(ctx, destDSN)
	if err != nil {
		return err
	}
	defer dest.Close(ctx)

	fmt.Println("Connected to source and destination.")

	// 3. Ensure source table exists.
	if err := ensureSourceUsersTable(ctx, source); err != nil {
		return err
	}

	// 4. Inspect source schema.
	schema, err := readTableSchema(ctx, source, "public", "users")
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
