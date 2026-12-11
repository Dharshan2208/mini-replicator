package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type SnapshotResult struct {
	SlotName        string
	ConsistentPoint string
	SnapshotName    string
	RowsCopied      int64
}

// Concept :
// A normal Postgres connection can't create logical replication slots or stream WAL. For that we need a
// replication connection, which Postgres serves through a walsender process instead of a regular backend.
// We opt into this at connect time with the replication startup parameter:
// replication=database is logical replication mode. The connection is attached to the database in DSN,
// which logical decoding requires because it decodes one database's changes.
// replication=true is physical replication (whole-cluster WAL, used for streaming standbys).
// It's the wrong mode here.

func buildReplicationDSN(dsn string) (string, error) {
	// TODO: parse dsn with url.Parse, set query param "replication" = "database", return u.String()
	u, err := url.Parse(dsn)
	if err != nil {
		return "", fmt.Errorf("parse dsn : %w", err)
	}

	q := u.Query()
	q.Set("replication", "database")
	u.RawQuery = q.Encode()

	return u.String(), nil
}

// Instead of using pgx we use pgconn because pgx adds preapred statements and the extended protocol
// on top which a walsender rejects so pgconn is the low level that sends raw ptotocol
// messages and pglogrepl is built on it.The caller owns the connecn and must close it
func connectReplication(ctx context.Context, dsn string) (*pgconn.PgConn, error) {
	replDSN, err := buildReplicationDSN(dsn)
	if err != nil {
		return nil, err
	}
	conn, err := pgconn.Connect(ctx, replDSN)
	if err != nil {
		return nil, fmt.Errorf("connect replication: %w", err)
	}
	return conn, nil
}

// a publication is the server sice list of tables whose changes pgoutput will emit and
// without one the slot decodes nothing usefule and ddl cant take $1 parameters
// so identifiers must be build into the string
func ensurePublication(ctx context.Context, source *pgx.Conn, pubName, schema, table string) error {
	// TODO: Postgres has no `CREATE PUBLICATION IF NOT EXISTS`!
	//       Query `SELECT EXISTS(SELECT 1 FROM pg_publication WHERE pubname =$1)`
	//       If false, run `CREATE PUBLICATION <pubName> FOR TABLE <schema>.<table>`

	var exists bool
	err := source.QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM pg_publication WHERE pubname = $1)`,
		pubName).Scan(&exists)
	if err != nil {
		return fmt.Errorf("check publication: %w", err)
	}

	if exists {
		return nil
	}

	q := fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s",
		pgx.Identifier{pubName}.Sanitize(),
		pgx.Identifier{schema, table}.Sanitize())

	if _, err := source.Exec(ctx, q); err != nil {
		return fmt.Errorf("create publication: %w", err)
	}
	return nil
}

// this pins a wal position(the consistent point an LSN), postgres retains all the wal from
// there on until the slot is consumed
// with the export snapshot it gives snapshot name that sees the db exactly the same as LSN
func createLogicalSlot(ctx context.Context, replConn *pgconn.PgConn, slotName string) (consistentPoint, snapshotName string, err error) {
	// TODO: call pglogrepl.CreateReplicationSlot(ctx, replConn, slotName,
	// "pgoutput", pglogrepl.CreateReplicationSlotOptions{...})
	//  Use pglogrepl.LogicalReplication mode and SnapshotAction exporting the snapshot
	//  (check `go doc github.com/jackc/pglogrepl.CreateReplicationSlotOptions` after `go get`!).
	//   Note: for Stage 3 re-runs before Stage 5 resume logic exists, decide how to handle an
	//   already-existing slot (e.g., drop and recreate on source or return a clear error).

	res, err := pglogrepl.CreateReplicationSlot(ctx, replConn, slotName, "pgoutput",
		pglogrepl.CreateReplicationSlotOptions{
			Temporary:      false,
			SnapshotAction: "EXPORT_SNAPSHOT",
			Mode:           pglogrepl.LogicalReplication,
		})
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "42710" { // duplicate_object
			return "", "", fmt.Errorf(
				"replication slot %q already exists; drop it with SELECT pg_drop_replication_slot('%s') or resume: %w",
				slotName, slotName, err)
		}
		return "", "", fmt.Errorf("create slot: %w", err)
	}
	return res.ConsistentPoint, res.SnapshotName, nil
}

var snapshotRe = regexp.MustCompile(`^[0-9A-Fa-f-]+$`)

// SET TRANSACTION SNAPSHOT makes this transaction see the data as of the slot's consistent point.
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

	if !snapshotRe.MatchString(snapshotName) {
		return 0, fmt.Errorf("invalid snapshot name %q", snapshotName)
	}

	qualified := pgx.Identifier{schema, table}.Sanitize()

	sourceTx, err := source.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return 0, fmt.Errorf("begin source tx: %w", err)
	}
	defer sourceTx.Rollback(context.Background())

	// must be the first statement in the transaction
	if _, err := sourceTx.Exec(ctx, fmt.Sprintf("SET TRANSACTION SNAPSHOT '%s'", snapshotName)); err != nil {
		return 0, fmt.Errorf("set snapshot: %w", err)
	}

	var buf bytes.Buffer
	if _, err := sourceTx.Conn().PgConn().CopyTo(ctx, &buf,
		fmt.Sprintf("COPY %s TO STDOUT", qualified)); err != nil {
		return 0, fmt.Errorf("copy out: %w", err)
	}
	if err := sourceTx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit source: %w", err)
	}

	destTx, err := dest.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin dest tx: %w", err)
	}
	defer destTx.Rollback(context.Background())

	// a failed re-run rolls back and leaves the old state, instead of leaving us with an empty table.
	if _, err := destTx.Exec(ctx, "TRUNCATE "+qualified); err != nil {
		return 0, fmt.Errorf("truncate dest: %w", err)
	}
	tag, err := destTx.Conn().PgConn().CopyFrom(ctx, &buf,
		fmt.Sprintf("COPY %s FROM STDIN", qualified))
	if err != nil {
		return 0, fmt.Errorf("copy in: %w", err)
	}
	if err := destTx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit dest: %w", err)
	}

	// there is one issue is that all data are in ram so
	// future i can do io.Pipe with copy out goroutine

	return tag.RowsAffected(), nil
}

func takeConsistentSnapshot(ctx context.Context, cfg Config, source *pgx.Conn, dest *pgx.Conn, pubName string, slotName string) (SnapshotResult, error) {
	// TODO: orchestrate the exact seam order:
	//       1. ensurePublication
	//       2. connectReplication (defer Close(context.Background()))
	//       3. createLogicalSlot -> gets consistentPoint + snapshotName
	//       4. copyTableSnapshot while replConn is STILL OPEN and idle!
	//       5. return SnapshotResult

	if err := ensurePublication(ctx, source, pubName, cfg.Schema, cfg.Table); err != nil {
		return SnapshotResult{}, err
	}

	replConn, err := connectReplication(ctx, cfg.SourceDSN)
	if err != nil {
		return SnapshotResult{}, err
	}
	defer replConn.Close(context.Background())

	consistentPoint, snapshotName, err := createLogicalSlot(ctx, replConn, slotName)
	if err != nil {
		return SnapshotResult{}, err
	}

	// replConn is still open and idle, so the exported snapshot is still valid
	rows, err := copyTableSnapshot(ctx, source, dest, snapshotName, cfg.Schema, cfg.Table)
	if err != nil {
		dropCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		// don't leave an orphaned slot pinning WAL on the source
		_ = pglogrepl.DropReplicationSlot(dropCtx, replConn, slotName,
			pglogrepl.DropReplicationSlotOptions{Wait: true})
		return SnapshotResult{}, err
	}

	return SnapshotResult{
		SlotName:        slotName,
		ConsistentPoint: consistentPoint,
		SnapshotName:    snapshotName,
		RowsCopied:      rows,
	}, nil
}
