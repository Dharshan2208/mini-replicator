package main

import (
	"context"

	"github.com/jackc/pgx/v5"
)

type Column struct {
	Name       string
	DataType   string
	IsNullable bool
	OrdinalPos int
}

type TableSchema struct {
	Scheme      string
	Name        string
	Columns     []Column
	PrimaryKeys []string
}

func connectDB(ctx context.Context, dsc string) (*pgx.Conn, error) {
	// TODO: pgx.Connect, Ping, wrap errors with %w, close conn if Ping fails
    return nil, nil
}

func ensureSourceUsersTable(ctx context.Context,conn *pgx.Conn) error{
	// TODO: CREATE TABLE IF NOT EXISTS public.users with a PRIMARY KEY
    return nil
}

func readTableSchema(ctx context.Context,conn *pgx.Conn,schemaName,tableName string) (TableSchema, error){
    // TODO: query information_schema.columns (ordered by ordinal_position) check rows.Err() after iterating!
    // TODO: query information_schema.table_constraints JOIN information_schema.key_column_usage

	return TableSchema{},nil
}

func buildCreateTableSQL(ts TableSchema) (string,error){
	// TODO: validate ts has columns (and a PK)
    // TODO: build a deterministic `CREATE TABLE IF NOT EXISTS <schema>.<table> (...)` string
	return "",nil
}

func applySchemaToDest(ctx context.Context,dest *pgx.Conn,ddl string) error{
	// TODO: execute ddl on dest
	return nil
}

func main() {
	// TODO: create a root context (e.g., context.Background())
	// TODO: connect to source and dest DBs using connectDB; defer Close on both
	// TODO: call ensureSourceUsersTable on source
	// TODO: call readTableSchema on source for ("public", "users")
	// TODO: call buildCreateTableSQL to generate the destination DDL
	// TODO: call applySchemaToDest on dest
	// TODO: print the inspected schema and generated DDL so you can verify it
}
