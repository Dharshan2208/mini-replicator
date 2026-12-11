package main

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type SnapshotResult struct {
	SlotName        string
	ConsistentPoint string
	SnapshotName    string
	RowsCopied      int64
}

func buildReplicationDSN(dsn string) (string, error) {
	// TODO: parse dsn with url.Parse, set query param "replication" = "database", return u.String()
	return "", nil
}

func connectReplication(ctx context.Context, dsn string) (*pgconn.PgConn, error) {
	// TODO: buildReplicationDSN(dsn), then pgconn.Connect(ctx, replDSN)
	return nil, nil
}

func ensurePublication(ctx context.Context, source *pgx.Conn, pubName, schema, table string) error {
	// TODO: Postgres has no `CREATE PUBLICATION IF NOT EXISTS`!
	//       Query `SELECT EXISTS(SELECT 1 FROM pg_publication WHERE pubname =$1)`
	//       If false, run `CREATE PUBLICATION <pubName> FOR TABLE <schema>.<table>`
	return nil
}

func createLogicalSlot(ctx context.Context, replConn *pgconn.PgConn, slotName string) (consistentPoint, snapshotName string, err error) {
	// TODO: call pglogrepl.CreateReplicationSlot(ctx, replConn, slotName,
	// "pgoutput", pglogrepl.CreateReplicationSlotOptions{...})
	//  Use pglogrepl.LogicalReplication mode and SnapshotAction exporting the snapshot
	//  (check `go doc github.com/jackc/pglogrepl.CreateReplicationSlotOptions` after `go get`!).
	//   Note: for Stage 3 re-runs before Stage 5 resume logic exists, decide how to handle an
	//   already-existing slot (e.g., drop and recreate on source or return a clear error).
	return "", "", nil
}

func copyTableSnapshot(ctx context.Context, source *pgx.Conn, dest *pgx.Conn, snapshotName string, schema string, table string) (int64, error) {
	// TODO: begin a REPEATABLE READ, ReadOnly transaction on source:
	//       sourceTx, err := source.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	//       defer sourceTx.Rollback(context.Background())
	// TODO: run `SET TRANSACTION SNAPSHOT '<snapshotName>'` on sourceTx
	//       Watch out: Postgres does NOT allow $1 parameters in SET TRANSACTION SNAPSHOT!
	//       Validate/quote snapshotName safely (e.g., reject anything outside [0-9A-Fa-f-]).
	// TODO: copy rows into a bytes.Buffer via sourceTx.Conn().PgConn().CopyTo(ctx, &buf, "COPY ... TO STDOUT")
	// TODO: begin a tx on dest (defer destTx.Rollback(context.Background())),
	//       TRUNCATE <schema>.<table> (so re-runs stay clean),
	//       load buf via destTx.Conn().PgConn().CopyFrom(ctx, &buf, "COPY ...FROM STDIN"),
	//       and destTx.Commit(ctx)
	// TODO: commit sourceTx and return rowsCopied (from CopyFrom CommandTag.RowsAffected())
	return 0, nil
}

func takeConsistentSnapshot(ctx context.Context, cfg Config, source *pgx.Conn, dest *pgx.Conn, pubName string, slotName string) (SnapshotResult, error) {
	// TODO: orchestrate the exact seam order:
	//       1. ensurePublication
	//       2. connectReplication (defer Close(context.Background()))
	//       3. createLogicalSlot -> gets consistentPoint + snapshotName
	//       4. copyTableSnapshot while replConn is STILL OPEN and idle!
	//       5. return SnapshotResult
	return SnapshotResult{}, nil
}
