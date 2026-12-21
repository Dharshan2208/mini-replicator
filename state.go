package main

import (
	"context"
	"fmt"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
)

const phaseStreaming = "streaming"

type MigrationState struct {
	SlotName   string
	AppliedLSN pglogrepl.LSN
	Phase      string
}

func ensureMigrationStateTable(ctx context.Context, dest *pgx.Conn) error {
	// TODO: CREATE TABLE IF NOT EXISTS public._migration_state (
	//           slot_name   TEXT PRIMARY KEY,
	//           applied_lsn TEXT NOT NULL,
	//           phase       TEXT NOT NULL,
	//           updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
	//       );
	//       Wrap error with %w.
}

func loadMigrationState(ctx context.Context, dest *pgx.Conn, slotName string) (MigrationState, bool, error) {
	// TODO: SELECT slot_name, applied_lsn, phase FROM public._migration_state
	// WHERE slot_name = $1
	// TODO: if errors.Is(err, pgx.ErrNoRows), return MigrationState{}, false,nil
	// TODO: parse applied_lsn with pglogrepl.ParseLSN(lsnStr)
	// TODO: return MigrationState{...}, true, nil
	return MigrationState{}, false, nil
}

func saveMigrationStateTx(ctx context.Context, tx pgx.Tx, slotName string, lsn pglogrepl.LSN, phase string) error {
	// TODO: UPSERT into public._migration_state using tx.Exec (NOT dest.Exec!):
	//       INSERT INTO public._migration_state (slot_name, applied_lsn,phase, updated_at)
	//       VALUES ($1, $2, $3, now())
	//       ON CONFLICT (slot_name) DO UPDATE
	//         SET applied_lsn = EXCLUDED.applied_lsn,
	//             phase       = EXCLUDED.phase,
	//             updated_at  = now();
	//       Pass lsn.String() for $2. Wrap error with %w.
	return nil
}
