package main

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

var identRe = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)

func relName(rel *pglogrepl.RelationMessage) string {
	return pgx.Identifier{rel.Namespace, rel.RelationName}.Sanitize()
}

// keyWhere builds `"col" = $n AND ...` from the key columns of a tuple.
// argStart is the number of the first placeholder to use.
func keyWhere(rel *pglogrepl.RelationMessage, tup *pglogrepl.TupleData, argStart int) (string, []any, error) {
	if len(tup.Columns) != len(rel.Columns) {
		return "", nil, fmt.Errorf("tuple has %d columns, relation %s has %d",
			len(tup.Columns), relName(rel), len(rel.Columns))
	}
	var conds []string
	var args []any
	for i, rc := range rel.Columns {
		if rc.Flags&1 != 1 { // bit 1 = part of the replica identity key
			continue
		}
		val, isToast, err := decodeTupleColumn(tup.Columns[i])
		if err != nil {
			return "", nil, err
		}
		if isToast {
			return "", nil, fmt.Errorf("key column %q arrived as unchanged TOAST", rc.Name)
		}
		col := pgx.Identifier{rc.Name}.Sanitize()
		if val == nil {
			conds = append(conds, col+" IS NULL") // "= NULL" never matches
			continue
		}
		args = append(args, val)
		conds = append(conds, fmt.Sprintf("%s = $%d", col, argStart+len(args)-1))
	}
	if len(conds) == 0 {
		return "", nil, fmt.Errorf("no key columns for %s (replica identity?)", relName(rel))
	}
	return strings.Join(conds, " AND "), args, nil
}

type CDCConfig struct {
	SourceDSN       string
	DestDSN         string
	SlotName        string
	PublicationName string
	StartLSN        pglogrepl.LSN
}

type CDCStats struct {
	TxApplied int64
	Inserts   int64
	Updates   int64
	Deletes   int64
}

type cdcState struct {
	dest       *pgx.Conn
	relations  map[uint32]*pglogrepl.RelationMessage
	activeTx   pgx.Tx
	appliedLSN pglogrepl.LSN // updated ONLY after activeTx.Commit succeeds!
	stats      CDCStats
	slotName   string
}

func startLogicalStream(ctx context.Context, replConn *pgconn.PgConn, cfg CDCConfig) error {
	if !identRe.MatchString(cfg.PublicationName) {
		return fmt.Errorf("invalid publication name %q", cfg.PublicationName)
	}
	if !identRe.MatchString(cfg.SlotName) {
		return fmt.Errorf("invalid slot name %q", cfg.SlotName)
	}

	return pglogrepl.StartReplication(ctx, replConn, cfg.SlotName, cfg.StartLSN, pglogrepl.StartReplicationOptions{
		Mode: pglogrepl.LogicalReplication,
		PluginArgs: []string{
			"proto_version '1'",
			fmt.Sprintf("publication_names '%s'", cfg.PublicationName),
		},
	})
}

// Acknowledgement that drives everything.The flush postion tells the source
// "eveyrthing" up to this LSN is durable on my side and we may discard that WAL
func sendStatusUpdate(ctx context.Context, replConn *pgconn.PgConn, lsn pglogrepl.LSN) error {
	return pglogrepl.SendStandbyStatusUpdate(ctx, replConn, pglogrepl.StandbyStatusUpdate{
		WALWritePosition: lsn,
		WALFlushPosition: lsn,
		WALApplyPosition: lsn,
	})
}

func decodeTupleColumn(col *pglogrepl.TupleDataColumn) (val any, isToast bool, err error) {
	switch col.DataType {
	case pglogrepl.TupleDataTypeNull:
		return nil, false, nil
	case pglogrepl.TupleDataTypeText:
		return string(col.Data), false, nil
	case pglogrepl.TupleDataTypeToast:
		return nil, true, nil
	default:
		return nil, false, fmt.Errorf("unsupported tuple data type %q", col.DataType)
	}
}

// Mesaages carry relationid and never the tablename so the name and the column list
// arrive earlier in a raltionmessage which we cache.
func applyInsert(ctx context.Context, st *cdcState, msg *pglogrepl.InsertMessage) error {
	rel, ok := st.relations[msg.RelationID]
	if !ok {
		return fmt.Errorf("insert: unknown relation id %d", msg.RelationID)
	}
	if st.activeTx == nil {
		return fmt.Errorf("insert outside transaction")
	}
	if msg.Tuple == nil || len(msg.Tuple.Columns) != len(rel.Columns) {
		return fmt.Errorf("insert: malformed tuple for %s", relName(rel))
	}

	cols := make([]string, 0, len(rel.Columns))
	phs := make([]string, 0, len(rel.Columns))
	args := make([]any, 0, len(rel.Columns))
	for i, c := range msg.Tuple.Columns {
		val, isToast, err := decodeTupleColumn(c)
		if err != nil {
			return fmt.Errorf("insert %s.%s: %w", relName(rel), rel.Columns[i].Name, err)
		}
		if isToast {
			return fmt.Errorf("insert %s: unchanged TOAST in INSERT is invalid", relName(rel))
		}
		cols = append(cols, pgx.Identifier{rel.Columns[i].Name}.Sanitize())
		phs = append(phs, fmt.Sprintf("$%d", i+1))
		args = append(args, val)
	}

	sql := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)",
		relName(rel), strings.Join(cols, ", "), strings.Join(phs, ", "))
	if _, err := st.activeTx.Exec(ctx, sql, args...); err != nil {
		return fmt.Errorf("insert %s: %w", relName(rel), err)
	}
	st.stats.Inserts++
	return nil
}

// when oldtuple exsists : postgres only sends it if the key columns chnaged then the old key
// need to find the row and new key to overwrite it so without the old tuple we cant do i
func applyUpdate(ctx context.Context, st *cdcState, msg *pglogrepl.UpdateMessage) error {
	rel, ok := st.relations[msg.RelationID]
	if !ok {
		return fmt.Errorf("update: unknown relation id %d", msg.RelationID)
	}
	if st.activeTx == nil {
		return fmt.Errorf("update outside transaction")
	}
	if msg.NewTuple == nil || len(msg.NewTuple.Columns) != len(rel.Columns) {
		return fmt.Errorf("update: malformed new tuple for %s", relName(rel))
	}

	var sets []string
	var args []any
	for i, c := range msg.NewTuple.Columns {
		val, isToast, err := decodeTupleColumn(c)
		if err != nil {
			return fmt.Errorf("update %s.%s: %w", relName(rel), rel.Columns[i].Name, err)
		}
		if isToast {
			continue // unchanged out-of-line value: leave the destination's copy alone
		}
		args = append(args, val)
		sets = append(sets, fmt.Sprintf("%s = $%d",
			pgx.Identifier{rel.Columns[i].Name}.Sanitize(), len(args)))
	}
	if len(sets) == 0 {
		return nil
	}

	keyTuple := msg.OldTuple
	if keyTuple == nil {
		keyTuple = msg.NewTuple // key didn't change, so new == old for key columns
	}
	where, keyArgs, err := keyWhere(rel, keyTuple, len(args)+1)
	if err != nil {
		return fmt.Errorf("update %s: %w", relName(rel), err)
	}
	args = append(args, keyArgs...)

	sql := fmt.Sprintf("UPDATE %s SET %s WHERE %s", relName(rel), strings.Join(sets, ", "), where)
	tag, err := st.activeTx.Exec(ctx, sql, args...)
	if err != nil {
		return fmt.Errorf("update %s: %w", relName(rel), err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("update %s matched 0 rows (destination diverged)", relName(rel))
	}
	st.stats.Updates++
	return nil
}

// he new row is gone, so only OldTuple exists. With default replica identity it contains just
// the key columns, and the others are NULL placeholders, which is why keyWhere filters by
// the flag.
func applyDelete(ctx context.Context, st *cdcState, msg *pglogrepl.DeleteMessage) error {
	rel, ok := st.relations[msg.RelationID]
	if !ok {
		return fmt.Errorf("delete: unknown relation id %d", msg.RelationID)
	}
	if st.activeTx == nil {
		return fmt.Errorf("delete outside transaction")
	}
	if msg.OldTuple == nil {
		return fmt.Errorf("delete %s: no old tuple (replica identity NOTHING?)", relName(rel))
	}

	where, args, err := keyWhere(rel, msg.OldTuple, 1)
	if err != nil {
		return fmt.Errorf("delete %s: %w", relName(rel), err)
	}
	sql := fmt.Sprintf("DELETE FROM %s WHERE %s", relName(rel), where)
	tag, err := st.activeTx.Exec(ctx, sql, args...)
	if err != nil {
		return fmt.Errorf("delete %s: %w", relName(rel), err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("delete %s matched 0 rows (destination diverged)",
			relName(rel))
	}
	st.stats.Deletes++
	return nil
}

func handleLogicalMessage(ctx context.Context, st *cdcState, msg pglogrepl.Message) error {
	switch m := msg.(type) {
	case *pglogrepl.BeginMessage:
		if st.activeTx != nil {
			return fmt.Errorf("begin while a transaction is already active")
		}
		tx, err := st.dest.Begin(ctx)
		if err != nil {
			return fmt.Errorf("begin dest tx: %w", err)
		}
		st.activeTx = tx

	case *pglogrepl.RelationMessage:
		st.relations[m.RelationID] = m

	case *pglogrepl.InsertMessage:
		return applyInsert(ctx, st, m)
	case *pglogrepl.UpdateMessage:
		return applyUpdate(ctx, st, m)
	case *pglogrepl.DeleteMessage:
		return applyDelete(ctx, st, m)

	case *pglogrepl.CommitMessage:
		if st.activeTx == nil {
			return fmt.Errorf("commit without active transaction")
		}
		if err := saveMigrationStateTx(ctx, st.activeTx, st.slotName, m.TransactionEndLSN, phaseStreaming); err != nil {
			return err
		}
		if err := st.activeTx.Commit(ctx); err != nil {
			return fmt.Errorf("commit dest tx: %w", err)
		}
		st.activeTx = nil
		st.appliedLSN = m.TransactionEndLSN // only after commit succeeded
		st.stats.TxApplied++

	case *pglogrepl.TruncateMessage:
		return fmt.Errorf("TRUNCATE is not supported yet; refusing to silently diverge")

	case *pglogrepl.OriginMessage, *pglogrepl.TypeMessage:
		// not needed for this replicator
	}
	return nil
}

// Concept :
// Two connections: The source connection is in replication mode and speaks the streaming protocol.
// The destination is a normal connection. They are dedicated and not pooled.

// Receive loop: The server sends CopyData frames. The first byte distinguishes
// the two kinds: 'k' keepalive and 'w' XLogData, which wraps the decoded logical message.

// Why the 10s deadline: The source has a wal_sender_timeout (default 60s) and drops we if
// it hears nothing. An idle timeout is the cue to send a status update.

// Keepalive replies: On ReplyRequested we ack st.appliedLSN, not pkm.ServerWALEnd.
// Acking the server's end position would claim we'd applied data we haven't.
func runCDC(ctx context.Context, cfg CDCConfig, wg *sync.WaitGroup, errCh chan<- error) {
	defer wg.Done()

	fail := func(err error) {
		if ctx.Err() != nil { // shutdown, not a real failure
			return
		}
		select {
		case errCh <- err: // make errCh buffered (size >= 1)
		case <-ctx.Done():
		}
	}

	dest, err := connectDB(ctx, cfg.DestDSN)
	if err != nil {
		fail(fmt.Errorf("connect dest: %w", err))
		return
	}
	defer dest.Close(context.Background())

	replConn, err := connectReplication(ctx, cfg.SourceDSN)
	if err != nil {
		fail(fmt.Errorf("connect replication: %w", err))
		return
	}
	defer replConn.Close(context.Background())

	if err := startLogicalStream(ctx, replConn, cfg); err != nil {
		fail(fmt.Errorf("start stream: %w", err))
		return
	}

	st := &cdcState{
		dest:       dest,
		relations:  make(map[uint32]*pglogrepl.RelationMessage),
		appliedLSN: cfg.StartLSN,
		slotName:   cfg.SlotName,
	}
	defer func() {
		if st.activeTx != nil {
			_ = st.activeTx.Rollback(context.Background())
		}
		fmt.Printf("cdc stopped: %+v appliedLSN=%s\n", st.stats, st.appliedLSN)
	}()

	const ackEvery = 10 * time.Second
	lastAck := time.Now()
	ack := func() error {
		if err := sendStatusUpdate(ctx, replConn, st.appliedLSN); err != nil {
			return err
		}
		lastAck = time.Now()
		return nil
	}

	for ctx.Err() == nil {
		rctx, cancel := context.WithTimeout(ctx, ackEvery)
		raw, err := replConn.ReceiveMessage(rctx)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if pgconn.Timeout(err) { // idle: send keepalive status
				if err := ack(); err != nil {
					fail(fmt.Errorf("status update: %w", err))
					return
				}
				continue
			}
			fail(fmt.Errorf("receive: %w", err))
			return
		}

		switch m := raw.(type) {
		case *pgproto3.ErrorResponse:
			fail(pgconn.ErrorResponseToPgError(m))
			return

		case *pgproto3.CopyData:
			if len(m.Data) == 0 {
				continue
			}
			switch m.Data[0] {
			case pglogrepl.PrimaryKeepaliveMessageByteID:
				pkm, err := pglogrepl.ParsePrimaryKeepaliveMessage(m.Data[1:])
				if err != nil {
					fail(fmt.Errorf("parse keepalive: %w", err))
					return
				}
				if pkm.ReplyRequested {
					if err := ack(); err != nil {
						fail(fmt.Errorf("status update: %w", err))
						return
					}
				}

			case pglogrepl.XLogDataByteID:
				xld, err := pglogrepl.ParseXLogData(m.Data[1:])
				if err != nil {
					fail(fmt.Errorf("parse xlogdata: %w", err))
					return
				}
				logicalMsg, err := pglogrepl.Parse(xld.WALData)
				if err != nil {
					fail(fmt.Errorf("parse logical message: %w", err))
					return
				}
				prev := st.appliedLSN
				if err := handleLogicalMessage(ctx, st, logicalMsg); err != nil {
					fail(err)
					return
				}
				if st.appliedLSN > prev || time.Since(lastAck) >= ackEvery {
					if err := ack(); err != nil {
						fail(fmt.Errorf("status update: %w", err))
						return
					}
				}
			}
		}
	}
}
