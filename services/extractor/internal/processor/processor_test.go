package processor

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Sangsty/nexus/services/extractor/internal/event"
	"github.com/Sangsty/nexus/services/extractor/internal/extract"
	"github.com/Sangsty/nexus/services/extractor/internal/fail"
	"github.com/Sangsty/nexus/services/extractor/internal/metrics"
)

// ---- fakes ----

type fakeStore struct {
	mu        sync.Mutex
	objects   map[string][]byte
	failGets  int // fail this many Gets with a transient error first
	getCalls  int
	putCounts map[string]int
}

func newStore() *fakeStore {
	return &fakeStore{objects: map[string][]byte{}, putCounts: map[string]int{}}
}

func (s *fakeStore) Get(_ context.Context, key string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.getCalls++
	if s.failGets > 0 {
		s.failGets--
		return nil, errors.New("connection reset by peer")
	}
	b, ok := s.objects[key]
	if !ok {
		return nil, ErrNotFound
	}
	return b, nil
}

func (s *fakeStore) Put(_ context.Context, key string, data []byte, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[key] = append([]byte(nil), data...)
	s.putCounts[key]++
	return nil
}

// fakeRepo mimics the transactional semantics of the Postgres repo: the processed-event
// insert and the outbox insert succeed or fail together.
type fakeRepo struct {
	mu          sync.Mutex
	processed   map[string]bool
	outbox      []OutboxEvent
	status      map[string]string
	failCommits int
}

func newRepo() *fakeRepo {
	return &fakeRepo{processed: map[string]bool{}, status: map[string]string{}}
}

func (r *fakeRepo) IsProcessed(_ context.Context, consumer, id string) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.processed[consumer+"/"+id], nil
}

func (r *fakeRepo) MarkExtracting(_ context.Context, taskID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.status[taskID] = "extracting"
	return nil
}

func (r *fakeRepo) Complete(_ context.Context, c Completion) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failCommits > 0 {
		r.failCommits--
		return false, errors.New("db connection lost")
	}
	k := c.Consumer + "/" + c.EventID
	if r.processed[k] {
		return false, nil
	}
	r.processed[k] = true
	r.status[c.TaskID] = "extracted"
	r.outbox = append(r.outbox, c.Outbox)
	return true, nil
}

func (r *fakeRepo) DeadLetter(_ context.Context, d DeadLetter) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	k := d.Consumer + "/" + d.EventID
	if r.processed[k] {
		return false, nil
	}
	r.processed[k] = true
	if d.TaskID != "" {
		r.status[d.TaskID] = "dead_lettered"
	}
	r.outbox = append(r.outbox, d.Outbox)
	return true, nil
}

type fakePDF struct{ pages []string }

func (f fakePDF) Pages([]byte) ([]string, error) { return f.pages, nil }

// ---- helpers ----

const docKey = "documents/u1/d1/original"

func setup(t *testing.T) (*Processor, *fakeStore, *fakeRepo, *metrics.Registry) {
	t.Helper()
	store, repo, m := newStore(), newRepo(), metrics.NewRegistry()
	p := New(Config{
		Consumer: "extractor", ExtractedTopic: "nexus.documents.extracted", DLQTopic: "nexus.tasks.dlq",
		ChunkWords: 5, ChunkOverlap: 1, MaxAttempts: 3,
		BaseBackoff: time.Millisecond, MaxBackoff: 5 * time.Millisecond,
	}, store, repo, extract.Extractor{PDF: fakePDF{pages: []string{"page one text", "page two text"}}}, m,
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	p.sleep = func(context.Context, time.Duration) error { return nil }
	return p, store, repo, m
}

func submitted(t *testing.T, eventID, taskID, contentType string) Message {
	t.Helper()
	data, _ := json.Marshal(event.TaskSubmitted{
		TaskID: taskID, OwnerID: "u1", DocumentID: "d1", S3Key: docKey,
		ContentType: contentType, Type: "summarize", Params: map[string]any{},
	})
	raw, _ := json.Marshal(event.Envelope{
		EventID: eventID, EventType: event.TypeTaskSubmitted, SchemaVersion: 1,
		OccurredAt: time.Now(), Data: data,
	})
	return Message{Topic: "nexus.tasks.submitted", Partition: 0, Offset: 1, Value: raw}
}

func decode(t *testing.T, ev OutboxEvent, into any) event.Envelope {
	t.Helper()
	env, err := event.Parse(ev.Payload)
	if err != nil {
		t.Fatalf("outbox payload is not a valid envelope: %v", err)
	}
	if err := json.Unmarshal(env.Data, into); err != nil {
		t.Fatal(err)
	}
	return env
}

// ---- tests ----

func TestHappyPathWritesChunksAndEmitsEvent(t *testing.T) {
	p, store, repo, m := setup(t)
	store.objects[docKey] = []byte("alpha beta gamma delta epsilon zeta eta theta")

	if err := p.Handle(context.Background(), submitted(t, "e1", "t1", "text/plain")); err != nil {
		t.Fatal(err)
	}
	if len(repo.outbox) != 1 || repo.outbox[0].Topic != "nexus.documents.extracted" || repo.outbox[0].Key != "t1" {
		t.Fatalf("unexpected outbox: %+v", repo.outbox)
	}
	var out event.DocumentExtracted
	env := decode(t, repo.outbox[0], &out)
	if env.EventType != event.TypeDocumentExtracted {
		t.Fatalf("event type = %s", env.EventType)
	}
	// 8 words, window 5, overlap 1 -> [0,5) [4,8)
	if out.NumChunks != 2 || out.ChunksKey != "extracted/d1/chunks.jsonl" {
		t.Fatalf("unexpected output: %+v", out)
	}
	if lines := strings.Count(string(store.objects[out.ChunksKey]), "\n"); lines != 2 {
		t.Fatalf("chunks.jsonl has %d lines, want 2", lines)
	}
	if repo.status["t1"] != "extracted" || m.Count("ok") != 1 {
		t.Fatalf("status=%s ok=%d", repo.status["t1"], m.Count("ok"))
	}
}

func TestRedeliveredEventHasNoSecondEffect(t *testing.T) {
	p, store, repo, m := setup(t)
	store.objects[docKey] = []byte("some words here")
	msg := submitted(t, "e1", "t1", "text/plain")

	for i := 0; i < 3; i++ {
		if err := p.Handle(context.Background(), msg); err != nil {
			t.Fatal(err)
		}
	}
	if len(repo.outbox) != 1 {
		t.Fatalf("outbox has %d events, want exactly 1", len(repo.outbox))
	}
	if m.Count("ok") != 1 || m.Count("duplicate") != 2 {
		t.Fatalf("ok=%d duplicate=%d", m.Count("ok"), m.Count("duplicate"))
	}
	if store.getCalls != 1 {
		t.Fatalf("fast path should skip work on redelivery; got %d downloads", store.getCalls)
	}
}

// Crash window: two workers both pass the fast-path check (e.g. a rebalance moved the
// partition mid-processing) and race to commit. Exactly one commit must apply.
func TestConcurrentDuplicateWorkersCommitOnce(t *testing.T) {
	p, store, repo, m := setup(t)
	store.objects[docKey] = []byte("some words here")
	msg := submitted(t, "e1", "t1", "text/plain")

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := p.Handle(context.Background(), msg); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if len(repo.outbox) != 1 || m.Count("ok") != 1 {
		t.Fatalf("outbox=%d ok=%d, want 1/1", len(repo.outbox), m.Count("ok"))
	}
}

func TestTransientStorageErrorsAreRetried(t *testing.T) {
	p, store, repo, m := setup(t)
	store.objects[docKey] = []byte("some words here")
	store.failGets = 2 // MaxAttempts is 3

	if err := p.Handle(context.Background(), submitted(t, "e1", "t1", "text/plain")); err != nil {
		t.Fatal(err)
	}
	if store.getCalls != 3 || repo.status["t1"] != "extracted" || m.Count("ok") != 1 {
		t.Fatalf("gets=%d status=%s", store.getCalls, repo.status["t1"])
	}
}

func TestRetriesExhaustedGoesToDLQ(t *testing.T) {
	p, store, repo, m := setup(t)
	store.objects[docKey] = []byte("some words here")
	store.failGets = 99

	if err := p.Handle(context.Background(), submitted(t, "e1", "t1", "text/plain")); err != nil {
		t.Fatal(err)
	}
	if len(repo.outbox) != 1 || repo.outbox[0].Topic != "nexus.tasks.dlq" {
		t.Fatalf("expected one DLQ event, got %+v", repo.outbox)
	}
	var dl event.DeadLettered
	decode(t, repo.outbox[0], &dl)
	if dl.Attempts != 3 || !strings.Contains(dl.Reason, "retries exhausted") || dl.TaskID != "t1" {
		t.Fatalf("unexpected dead letter: %+v", dl)
	}
	if repo.status["t1"] != "dead_lettered" || m.Count("dead_lettered") != 1 {
		t.Fatalf("status=%s", repo.status["t1"])
	}
}

func TestPermanentErrorsSkipRetries(t *testing.T) {
	cases := map[string]struct {
		contentType string
		body        []byte
		missing     bool
	}{
		"missing object":   {contentType: "text/plain", missing: true},
		"unsupported type": {contentType: "image/png", body: []byte{0x89, 'P', 'N', 'G'}},
		"invalid utf8":     {contentType: "text/plain", body: []byte{0xff, 0xfe, 0xfd}},
		"empty text":       {contentType: "text/plain", body: []byte("   \n\n  ")},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			p, store, repo, _ := setup(t)
			if !tc.missing {
				store.objects[docKey] = tc.body
			}
			if err := p.Handle(context.Background(), submitted(t, "e1", "t1", tc.contentType)); err != nil {
				t.Fatal(err)
			}
			if store.getCalls != 1 {
				t.Fatalf("permanent error was retried: %d downloads", store.getCalls)
			}
			if repo.status["t1"] != "dead_lettered" {
				t.Fatalf("status = %s", repo.status["t1"])
			}
		})
	}
}

func TestMalformedMessageIsDeadLetteredNotCrashing(t *testing.T) {
	p, _, repo, _ := setup(t)
	msg := Message{Topic: "nexus.tasks.submitted", Partition: 2, Offset: 42, Value: []byte("not json{")}
	if err := p.Handle(context.Background(), msg); err != nil {
		t.Fatal(err)
	}
	if len(repo.outbox) != 1 || repo.outbox[0].Key != "kafka:nexus.tasks.submitted/2/42" {
		t.Fatalf("unexpected outbox: %+v", repo.outbox)
	}
	var dl event.DeadLettered
	decode(t, repo.outbox[0], &dl)
	var s string
	if err := json.Unmarshal(dl.OriginalEvent, &s); err != nil || s != "not json{" {
		t.Fatalf("original event not preserved: %s", dl.OriginalEvent)
	}
	// Redelivery of the same poison message is also a no-op.
	if err := p.Handle(context.Background(), msg); err != nil || len(repo.outbox) != 1 {
		t.Fatalf("poison message dead-lettered twice")
	}
}

func TestDatabaseOutageReturnsErrorSoOffsetIsNotCommitted(t *testing.T) {
	p, store, repo, _ := setup(t)
	store.objects[docKey] = []byte("some words here")
	repo.failCommits = 1
	msg := submitted(t, "e1", "t1", "text/plain")

	if err := p.Handle(context.Background(), msg); err == nil {
		t.Fatal("expected error when commit fails")
	}
	// The consumer loop retries; second attempt succeeds and S3 writes are simply overwritten.
	if err := p.Handle(context.Background(), msg); err != nil {
		t.Fatal(err)
	}
	if len(repo.outbox) != 1 || store.putCounts["extracted/d1/text.txt"] != 2 {
		t.Fatalf("outbox=%d puts=%d", len(repo.outbox), store.putCounts["extracted/d1/text.txt"])
	}
}

func TestOtherEventTypesAreSkipped(t *testing.T) {
	p, _, repo, m := setup(t)
	raw, _, _ := event.New("task.cancelled", map[string]string{"task_id": "t1"}, time.Now())
	if err := p.Handle(context.Background(), Message{Value: raw}); err != nil {
		t.Fatal(err)
	}
	if len(repo.outbox) != 0 || m.Count("skipped") != 1 {
		t.Fatal("unknown event type should be skipped")
	}
}

func TestPDFPagesAreCounted(t *testing.T) {
	p, store, repo, _ := setup(t)
	store.objects[docKey] = []byte("%PDF-1.4 ...")
	if err := p.Handle(context.Background(), submitted(t, "e1", "t1", "application/pdf")); err != nil {
		t.Fatal(err)
	}
	var out event.DocumentExtracted
	decode(t, repo.outbox[0], &out)
	if out.NumPages != 2 {
		t.Fatalf("pages = %d", out.NumPages)
	}
}

func TestShutdownDuringBackoffReturnsError(t *testing.T) {
	p, store, repo, _ := setup(t)
	store.objects[docKey] = []byte("some words here")
	store.failGets = 99
	ctx, cancel := context.WithCancel(context.Background())
	p.sleep = func(ctx context.Context, d time.Duration) error { cancel(); return ctx.Err() }

	if err := p.Handle(ctx, submitted(t, "e1", "t1", "text/plain")); err == nil {
		t.Fatal("expected context error on shutdown")
	}
	if len(repo.outbox) != 0 {
		t.Fatal("nothing should be committed when shutting down mid-retry")
	}
}

func TestBackoffIsBounded(t *testing.T) {
	p, _, _, _ := setup(t)
	for attempt := 1; attempt <= 70; attempt++ {
		if d := p.backoff(attempt); d <= 0 || d > p.cfg.MaxBackoff {
			t.Fatalf("attempt %d: backoff %v out of range", attempt, d)
		}
	}
}

var _ = fail.Permanent // keep import for readers jumping here from processor.go
