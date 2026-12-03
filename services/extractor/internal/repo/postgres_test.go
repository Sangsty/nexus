package repo

// Integration tests against a real, migrated Postgres. Skipped unless
// NEXUS_TEST_DATABASE_URL is set (CI sets it after running the gateway's Alembic migrations).

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Sangsty/nexus/services/extractor/internal/event"
	"github.com/Sangsty/nexus/services/extractor/internal/processor"
)

func setup(t *testing.T) (*Postgres, string) {
	t.Helper()
	url := os.Getenv("NEXUS_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("NEXUS_TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	db, err := New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)

	userID, docID, taskID := event.NewUUID(), event.NewUUID(), event.NewUUID()
	for _, q := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO users (id, email, password_hash, created_at) VALUES ($1::text::uuid, $2, 'x', now())`,
			[]any{userID, userID + "@test.dev"}},
		{`INSERT INTO documents (id, owner_id, filename, content_type, size_bytes, sha256, s3_key, created_at)
		  VALUES ($1::text::uuid, $2::text::uuid, 'f.txt', 'text/plain', 1, $1, 'k', now())`,
			[]any{docID, userID}},
		{`INSERT INTO tasks (id, owner_id, document_id, type, params, status, request_hash, attempts, created_at, updated_at)
		  VALUES ($1::text::uuid, $2::text::uuid, $3::text::uuid, 'summarize', '{}', 'queued', 'h', 0, now(), now())`,
			[]any{taskID, userID, docID}},
	} {
		if _, err := db.pool.Exec(ctx, q.sql, q.args...); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}
	return db, taskID
}

func outboxCount(t *testing.T, db *Postgres, key string) int {
	t.Helper()
	var n int
	if err := db.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM outbox_events WHERE key = $1`, key).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func taskStatus(t *testing.T, db *Postgres, taskID string) (status string, attempts int) {
	t.Helper()
	if err := db.pool.QueryRow(context.Background(),
		`SELECT status, attempts FROM tasks WHERE id = $1::text::uuid`, taskID).Scan(&status, &attempts); err != nil {
		t.Fatal(err)
	}
	return
}

func completion(taskID, eventID string) processor.Completion {
	payload, _, _ := event.New(event.TypeDocumentExtracted, event.DocumentExtracted{TaskID: taskID}, nowUTC())
	return processor.Completion{
		Consumer: "extractor-test", EventID: eventID, TaskID: taskID,
		Outbox: processor.OutboxEvent{Topic: "nexus.documents.extracted", Key: taskID, Payload: payload},
	}
}

func TestCompleteIsAtomicAndIdempotent(t *testing.T) {
	db, taskID := setup(t)
	ctx := context.Background()
	eventID := event.NewUUID()

	if err := db.MarkExtracting(ctx, taskID); err != nil {
		t.Fatal(err)
	}
	if s, _ := taskStatus(t, db, taskID); s != "extracting" {
		t.Fatalf("status = %s", s)
	}

	applied, err := db.Complete(ctx, completion(taskID, eventID))
	if err != nil || !applied {
		t.Fatalf("first complete: applied=%v err=%v", applied, err)
	}
	applied, err = db.Complete(ctx, completion(taskID, eventID))
	if err != nil || applied {
		t.Fatalf("second complete must be a no-op: applied=%v err=%v", applied, err)
	}
	if done, _ := db.IsProcessed(ctx, "extractor-test", eventID); !done {
		t.Fatal("event not recorded as processed")
	}
	if n := outboxCount(t, db, taskID); n != 1 {
		t.Fatalf("outbox rows = %d, want 1", n)
	}
	if s, a := taskStatus(t, db, taskID); s != "extracted" || a != 1 {
		t.Fatalf("status=%s attempts=%d", s, a)
	}
}

// Ten workers race to commit the same event; the primary key must let exactly one win.
func TestConcurrentCompletesApplyOnce(t *testing.T) {
	db, taskID := setup(t)
	eventID := event.NewUUID()

	var wins atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			applied, err := db.Complete(context.Background(), completion(taskID, eventID))
			if err != nil {
				t.Error(err)
			}
			if applied {
				wins.Add(1)
			}
		}()
	}
	wg.Wait()
	if wins.Load() != 1 || outboxCount(t, db, taskID) != 1 {
		t.Fatalf("wins=%d outbox=%d, want 1/1", wins.Load(), outboxCount(t, db, taskID))
	}
}

func TestDeadLetterMarksTaskAndWritesDLQEvent(t *testing.T) {
	db, taskID := setup(t)
	payload, _, _ := event.New(event.TypeTaskDeadLettered, event.DeadLettered{TaskID: taskID, Reason: "bad pdf"}, nowUTC())
	applied, err := db.DeadLetter(context.Background(), processor.DeadLetter{
		Consumer: "extractor-test", EventID: event.NewUUID(), TaskID: taskID, Reason: "bad pdf",
		Outbox: processor.OutboxEvent{Topic: "nexus.tasks.dlq", Key: taskID, Payload: payload},
	})
	if err != nil || !applied {
		t.Fatalf("applied=%v err=%v", applied, err)
	}
	var status, errText string
	if err := db.pool.QueryRow(context.Background(),
		`SELECT status, error FROM tasks WHERE id = $1::text::uuid`, taskID).Scan(&status, &errText); err != nil {
		t.Fatal(err)
	}
	if status != "dead_lettered" || errText != "bad pdf" {
		t.Fatalf("status=%s error=%s", status, errText)
	}
}

func nowUTC() time.Time { return time.Now().UTC() }
