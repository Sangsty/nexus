// Package repo implements processor.Repository on PostgreSQL. The schema is owned by the
// gateway's Alembic migrations (services/gateway/migrations).
package repo

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Sangsty/nexus/services/extractor/internal/event"
	"github.com/Sangsty/nexus/services/extractor/internal/processor"
)

// Parameters are passed as text and cast in SQL ($1::text::uuid). That keeps encoding
// unambiguous for pgx, and casting the parameter (not the column) still uses indexes.

type Postgres struct {
	pool *pgxpool.Pool
}

func New(ctx context.Context, url string) (*Postgres, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &Postgres{pool: pool}, nil
}

func (p *Postgres) Close()                         { p.pool.Close() }
func (p *Postgres) Ping(ctx context.Context) error { return p.pool.Ping(ctx) }

func (p *Postgres) IsProcessed(ctx context.Context, consumer, eventID string) (bool, error) {
	var exists bool
	err := p.pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM processed_events WHERE consumer = $1 AND event_id = $2)`,
		consumer, eventID).Scan(&exists)
	return exists, err
}

func (p *Postgres) MarkExtracting(ctx context.Context, taskID string) error {
	_, err := p.pool.Exec(ctx,
		`UPDATE tasks SET status = 'extracting', updated_at = now()
		 WHERE id = $1::text::uuid AND status IN ('pending', 'queued')`, taskID)
	return err
}

func (p *Postgres) Complete(ctx context.Context, c processor.Completion) (bool, error) {
	return p.inTx(ctx, c.Consumer, c.EventID, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx,
			`UPDATE tasks SET status = 'extracted', attempts = attempts + 1, error = NULL, updated_at = now()
			 WHERE id = $1::text::uuid`, c.TaskID); err != nil {
			return fmt.Errorf("update task: %w", err)
		}
		return insertOutbox(ctx, tx, c.Outbox)
	})
}

func (p *Postgres) DeadLetter(ctx context.Context, d processor.DeadLetter) (bool, error) {
	return p.inTx(ctx, d.Consumer, d.EventID, func(tx pgx.Tx) error {
		if d.TaskID != "" {
			if _, err := tx.Exec(ctx,
				`UPDATE tasks SET status = 'dead_lettered', attempts = attempts + 1, error = $2, updated_at = now()
				 WHERE id = $1::text::uuid`, d.TaskID, truncate(d.Reason, 2000)); err != nil {
				return fmt.Errorf("update task: %w", err)
			}
		}
		return insertOutbox(ctx, tx, d.Outbox)
	})
}

// inTx claims (consumer, eventID) and runs fn in the same transaction. If the event was
// already claimed, nothing is written and applied=false.
func (p *Postgres) inTx(ctx context.Context, consumer, eventID string, fn func(pgx.Tx) error) (applied bool, err error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() {
		if !applied || err != nil {
			_ = tx.Rollback(ctx) // no-op after a successful commit
		}
	}()

	tag, err := tx.Exec(ctx,
		`INSERT INTO processed_events (consumer, event_id, processed_at) VALUES ($1, $2, now())
		 ON CONFLICT (consumer, event_id) DO NOTHING`, consumer, eventID)
	if err != nil {
		return false, fmt.Errorf("claim event: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil // already processed by someone else
	}
	if err := fn(tx); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit: %w", err)
	}
	return true, nil
}

func insertOutbox(ctx context.Context, tx pgx.Tx, ev processor.OutboxEvent) error {
	if ev.Topic == "" || ev.Key == "" || len(ev.Payload) == 0 {
		return errors.New("incomplete outbox event")
	}
	_, err := tx.Exec(ctx,
		`INSERT INTO outbox_events (id, topic, key, payload, created_at, publish_attempts)
		 VALUES ($1::text::uuid, $2, $3, $4::text::jsonb, now(), 0)`,
		event.NewUUID(), ev.Topic, ev.Key, string(ev.Payload))
	if err != nil {
		return fmt.Errorf("insert outbox: %w", err)
	}
	return nil
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
