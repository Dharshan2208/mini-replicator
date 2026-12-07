package main

import (
	"context"
	"math/rand"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

type LoadConfig struct {
	DSN      string
	Interval time.Duration
}

type LoadStats struct {
	Inserts int64
	Updates int64
	Deletes int64
	NoOps   int64
}

type loadState struct {
	nextID    int64
	activeIDs []int64
	rng       *rand.Rand
}

const (
	opInsert = "insert"
	opUpdate = "update"
	opDelete = "delete"
)

func seedLoadState(ctx context.Context, conn *pgx.Conn) (*loadState, error) {
	// TODO: query COALESCE(MAX(id), 0) from public.users -> nextID = maxID + 1
	// TODO: query existing id values from public.users into activeIDs slice
	//(remember defer rows.Close() and rows.Err())
	// TODO: initialize rng (e.g.,rand.New(rand.NewSource(time.Now().UnixNano())))

	return nil, nil
}

func pickOperation(rng *rand.Rand, hasRows bool) string {
	// TODO: if !hasRows, always return opInsert
	// TODO: otherwise pick randomly (e.g., 50% opInsert, 35% opUpdate, 15% opDelete)
	return ""
}

func execInsert(ctx context.Context, conn *pgx.Conn, state *loadState) error {
	// TODO: take id := state.nextID and increment state.nextID
	// TODO: generate unique name, unique email (e.g. fmt.Sprintf("user-%d@example.com", id)), random age
	// TODO: INSERT INTO public.users (id, name, email, age) VALUES ($1, $2,$3, $4)
	// TODO: append id to state.activeIDs only after Exec succeeds
	return nil
}

func execUpdate(ctx context.Context, conn *pgx.Conn, state *loadState) (bool, error) {
	// TODO: pick a random index from state.activeIDs
	// TODO: UPDATE public.users SET name = $1, age = $2 WHERE id = $3
	// TODO: return tag.RowsAffected() > 0, err
	return false, nil
}

func execDelete(ctx context.Context, conn *pgx.Conn, state *loadState) (bool, error) {
	// TODO: pick a random index from state.activeIDs
	// TODO: DELETE FROM public.users WHERE id = $1
	// TODO: if tag.RowsAffected() > 0, remove that ID from state.activeIDs (O(1) swap-remove)
	// TODO: return tag.RowsAffected() > 0, err
	return false, nil
}

func runLoadGenerator(ctx context.Context, cfg LoadConfig, wg *sync.WaitGroup, errCh chan<- error) {
	// TODO: defer wg.Done()
	// TODO: connect dedicated DB connection with connectDB(ctx, cfg.DSN);
	//       defer Close(context.Background())
	// TODO: seedLoadState(ctx, conn)
	// TODO: create ticker := time.NewTicker(cfg.Interval) and defer ticker.Stop()
	// TODO: loop with select on <-ctx.Done() and <-ticker.C:
	//       - pickOperation, run execInsert/execUpdate/execDelete, update LoadStats
	//       - on err: if errors.Is(err, context.Canceled) || ctx.Err() != nil -> break cleanly
	//         otherwise send fmt.Errorf("load generator: %w", err) to errCh and return
	// TODO: print LoadStats summary before returning
}
