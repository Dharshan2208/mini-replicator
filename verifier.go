package main

import (
	"context"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
)

type TableDigest struct {
	RowCount int64
	HashHex  string
}

type VerifyResult struct {
	TargetLSN  pglogrepl.LSN
	AppliedLSN pglogrepl.LSN
	CaughtUp   bool
	Source     TableDigest
	Dest       TableDigest
	Match      bool
}

func currentSourceLSN(ctx context.Context, source *pgx.Conn) (pglogrepl.LSN, error) {
	// TODO: query `SELECT pg_current_wal_lsn()::text` on source
	// TODO: parse with pglogrepl.ParseLSN and return
	return 0, nil
}

func waitForZeroLag(ctx context.Context, dest *pgx.Conn, slotName string, targetLSN pglogrepl.LSN, timeout time.Duration) (appliedLSN pglogrepl.LSN, caughtUp bool, err error) {
	// TODO: create waitCtx, cancel := context.WithTimeout(ctx, timeout);
	// defer cancel()
	// TODO: ticker := time.NewTicker(50 * time.Millisecond); defer
	// ticker.Stop()
	// TODO: poll loadMigrationState(ctx, dest, slotName):
	//       - if found && st.AppliedLSN >= targetLSN -> return st.AppliedLSN,
	// true, nil
	//       - on <-waitCtx.Done():
	//           if ctx.Err() != nil -> return 0, false, ctx.Err()
	//           otherwise return lastAppliedLSN, false, nil (timed out; may
	// have non-published WAL)
	return 0, false, nil
}

func buildOrderedSelectSQL(schema TableSchema) (string, error) {
	// TODO: validate schema has Columns and PrimaryKeys
	// TODO: SELECT <quoted col1>, <quoted col2>, ... FROM <quoted
	// schema>.<quoted table>
	//       ORDER BY <quoted pk1>, <quoted pk2>, ...
	return "", nil
}

func hashOrderedRowsTx(ctx context.Context, tx pgx.Tx, selectSQL string) (TableDigest, error) {
	// TODO: rows, err := tx.Query(ctx, selectSQL) + defer rows.Close()
	// TODO: initialize h := sha256.New() and rowCount := int64(0)
	// TODO: for rows.Next():
	//       - iterate rows.RawValues()
	//       - feed each field via NULL tag (0) or non-NULL tag (1) + 4-byte
	// BigEndian length + bytes
	//         (also write a row boundary marker or column count if you want
	// extra clarity)
	//       - increment rowCount
	// TODO: check rows.Err()
	// TODO: return TableDigest{RowCount: rowCount, HashHex:
	// hex.EncodeToString(h.Sum(nil))}, nil
	return TableDigest{}, nil
}

func verifyReplication(ctx context.Context, source *pgx.Conn, dest *pgx.Conn, schema TableSchema, slotName string, lagTimeout time.Duration) (VerifyResult, error) {
	// TODO: 1. targetLSN, err := currentSourceLSN(ctx, source)
	// TODO: 2. appliedLSN, caughtUp, err := waitForZeroLag(ctx, dest,
	// slotName, targetLSN, lagTimeout)
	// TODO: 3. selectSQL, err := buildOrderedSelectSQL(schema)
	// TODO: 4. Open REPEATABLE READ READ ONLY tx on source (defer
	// Rollback(context.Background()))
	//          -> srcDigest, err := hashOrderedRowsTx(ctx, srcTx, selectSQL)
	//          -> commit srcTx
	// TODO: 5. Open REPEATABLE READ READ ONLY tx on dest (defer
	// Rollback(context.Background()))
	//          -> read dest's applied_lsn inside the SAME snapshot (so
	// applied_lsn matches rows!)
	//          -> dstDigest, err := hashOrderedRowsTx(ctx, dstTx, selectSQL)
	//          -> commit dstTx
	// TODO: 6. Match := srcDigest.RowCount == dstDigest.RowCount &&
	// srcDigest.HashHex == dstDigest.HashHex
	//          Return VerifyResult{...}
	return VerifyResult{}, nil
}
