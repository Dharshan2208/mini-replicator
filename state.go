package main

import (
	"context"
	"errors"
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

// Concept :
// So when the replicatior reads stream of changes from src postgres and applies
// them and in between if it crasshes it must know where to resume.Without that
// we either replay the chnages(causing duplicates) or ksip some(data loss)
// so we create a table which acts as checkpoint or bookmark saying it has
// applied changes eveyrthign upto lsn x

// creates the bookmark table if it doesnt exist
func ensureMigrationStateTable(ctx context.Context, dest *pgx.Conn) error {
	_, err := dest.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS public._migration_state (
			slot_name   TEXT PRIMARY KEY,
			applied_lsn TEXT NOT NULL,
			phase       TEXT NOT NULL,
			updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
		)`)
	if err != nil {
		return fmt.Errorf("create _migration_state table: %w", err)
	}
	return nil
}

// on startup it checks does it has a saved bookmark for a slot
func loadMigrationState(ctx context.Context, dest *pgx.Conn, slotName string) (MigrationState, bool, error) {
	var (
		st     MigrationState
		lsnStr string
	)

	err := dest.QueryRow(ctx, `
		SELECT slot_name, applied_lsn, phase
		FROM public._migration_state
		WHERE slot_name = $1`, slotName,
	).Scan(&st.SlotName, &lsnStr, &st.Phase)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return MigrationState{}, false, nil
		}
		return MigrationState{}, false, fmt.Errorf("load migration state for slot %q: %w", slotName, err)
	}

	lsn, err := pglogrepl.ParseLSN(lsnStr)
	if err != nil {
		return MigrationState{}, false, fmt.Errorf("parse applied_lsn %q: %w", lsnStr, err)
	}
	st.AppliedLSN = lsn

	return st, true, nil
}

// writes or updated the bookmark

// Why tx.Exec and not dest.Exec :
// so replicator applies a batch of changes, then saves the LSN as two separate operations:

// Crash after applying but before saving -> on restart we replay the batch - duplicate rows.
// Save first, crash before applying -> on restart we skip the batch -> lost data.

// The fix is to put both in one transaction:
// BEGIN
//   apply the row changes
//   save LSN checkpoint  <- saveMigrationStateTx
// COMMIT

func saveMigrationStateTx(ctx context.Context, tx pgx.Tx, slotName string, lsn pglogrepl.LSN, phase string) error {
	if slotName == "" {
		return fmt.Errorf("slot name cannot be empty")
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO public._migration_state (slot_name, applied_lsn, phase, updated_at)
		VALUES ($1, $2, $3, now())
		ON CONFLICT (slot_name) DO UPDATE
		  SET applied_lsn = EXCLUDED.applied_lsn,
		      phase       = EXCLUDED.phase,
		      updated_at  = now()`,
		slotName, lsn.String(), phase)
	if err != nil {
		return fmt.Errorf("save migration state for slot %q: %w", slotName, err)
	}
	return nil
}
