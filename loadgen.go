package main

import (
	"context"
	"errors"
	"fmt"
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
	var maxID int64
	err := conn.QueryRow(ctx, "SELECT COALESCE(MAX(id), 0) FROM public.users").Scan(&maxID)
	if err != nil {
		return nil, fmt.Errorf("query max id: %w", err)
	}

	rows, err := conn.Query(ctx, "SELECT id FROM public.users")
	if err != nil {
		return nil, fmt.Errorf("query ids: %w", err)
	}
	defer rows.Close()

	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan id: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate ids: %w", err)
	}

	return &loadState{
		nextID:    maxID + 1,
		activeIDs: ids,
		rng:       rand.New(rand.NewSource(time.Now().UnixNano())),
	}, nil
}

func pickOperation(rng *rand.Rand, hasRows bool) string {
	if !hasRows {
		return opInsert
	}
	n := rng.Intn(100)
	switch {
	case n < 50:
		return opInsert
	case n < 85:
		return opUpdate
	default:
		return opDelete
	}
}

func execInsert(ctx context.Context, conn *pgx.Conn, state *loadState) error {
	id := state.nextID
	state.nextID++

	name := fmt.Sprintf("user-%d", id)
	email := fmt.Sprintf("user-%d@example.com", id)
	age := 18 + state.rng.Intn(60)

	_, err := conn.Exec(ctx,
		"INSERT INTO public.users (id, name, email, age) VALUES ($1, $2, $3, $4)",
		id, name, email, age)
	if err != nil {
		return fmt.Errorf("insert user id=%d: %w", id, err)
	}

	state.activeIDs = append(state.activeIDs, id) // only after success
	return nil
}

func execUpdate(ctx context.Context, conn *pgx.Conn, state *loadState) (bool, error) {
	idx := state.rng.Intn(len(state.activeIDs))
	id := state.activeIDs[idx]

	name := fmt.Sprintf("updated-%d-%d", id, state.rng.Intn(1000000))
	age := 18 + state.rng.Intn(60)

	tag, err := conn.Exec(ctx,
		"UPDATE public.users SET name = $1, age = $2 WHERE id = $3",
		name, age, id)
	if err != nil {
		return false, fmt.Errorf("update user id=%d: %w", id, err)
	}
	return tag.RowsAffected() > 0, nil
}

func execDelete(ctx context.Context, conn *pgx.Conn, state *loadState) (bool, error) {
	idx := state.rng.Intn(len(state.activeIDs))
	id := state.activeIDs[idx]

	tag, err := conn.Exec(ctx, "DELETE FROM public.users WHERE id = $1", id)
	if err != nil {
		return false, fmt.Errorf("delete user id=%d: %w", id, err)
	}

	// O(1) removal: overwrite the slot with the last element, shrink the slice.
	// Order doesn't matter here, so this beats shifting everything left.
	last := len(state.activeIDs) - 1
	state.activeIDs[idx] = state.activeIDs[last]
	state.activeIDs = state.activeIDs[:last]

	return tag.RowsAffected() > 0, nil
}

func runLoadGenerator(ctx context.Context, cfg LoadConfig, wg *sync.WaitGroup, errCh chan<- error) {
	defer wg.Done()

	sendErr := func(err error) {
		if errors.Is(err, context.Canceled) || ctx.Err() != nil {
			return
		}

		select {
		case errCh <- fmt.Errorf("load generator: %w", err):
		case <-ctx.Done():
		}
	}

	conn, err := connectDB(ctx, cfg.DSN)
	if err != nil {
		sendErr(err)
		return
	}
	defer conn.Close(context.Background()) // ctx may already be cancelled at exit

	state, err := seedLoadState(ctx, conn)
	if err != nil {
		sendErr(err)
		return
	}

	if cfg.Interval <= 0 {
		sendErr(fmt.Errorf("invalid load interval %v: must be >0", cfg.Interval))
		return
	}

	ticker := time.NewTicker(cfg.Interval)
	defer ticker.Stop()

	var stats LoadStats
	defer func() {
		fmt.Printf("load generator stats: inserts=%d updates=%d deletes=%d noops=%d\n",
			stats.Inserts, stats.Updates, stats.Deletes, stats.NoOps)
	}()

loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case <-ticker.C:
			var err error
			switch pickOperation(state.rng, len(state.activeIDs) > 0) {
			case opInsert:
				if err = execInsert(ctx, conn, state); err == nil {
					stats.Inserts++
				}
			case opUpdate:
				var ok bool
				if ok, err = execUpdate(ctx, conn, state); err == nil {
					if ok {
						stats.Updates++
					} else {
						stats.NoOps++
					}
				}
			case opDelete:
				var ok bool
				if ok, err = execDelete(ctx, conn, state); err == nil {
					if ok {
						stats.Deletes++
					} else {
						stats.NoOps++
					}
				}
			}

			if err != nil {
				if errors.Is(err, context.Canceled) || ctx.Err() != nil {
					break loop // normal shutdown, not a failure
				}
				sendErr(err)
				return
			}
		}
	}
}
